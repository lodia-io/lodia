// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package auditcopy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/natefinch/lumberjack.v2"
)

const (
	testInterval = 10 * time.Millisecond
	maxBackups   = 4
	gapPrefix    = `{"kind":"AuditGap","apiVersion":"lodia.io/v1alpha1",`
	cutLine      = `{"kind":"Event","apiVersion":"audit.k8s.io/v1","level":"Metadata","auditID":"cut","stage":"Resp`
	microTime    = "2006-01-02T15:04:05.000000Z07:00"
)

type apiServer struct {
	t   *testing.T
	dir string
	log *lumberjack.Logger
	n   int
}

func newAPIServer(t *testing.T) *apiServer {
	t.Helper()
	a := &apiServer{t: t, dir: t.TempDir()}
	a.restart()
	return a
}

func (a *apiServer) path() string     { return filepath.Join(a.dir, "audit.log") }
func (a *apiServer) position() string { return filepath.Join(a.dir, "position.json") }

func (a *apiServer) restart() {
	if a.log != nil {
		_ = a.log.Close()
	}
	log := &lumberjack.Logger{Filename: a.path(), MaxSize: 100, MaxBackups: maxBackups}
	a.log = log
	a.t.Cleanup(func() { _ = log.Close() })
}

func (a *apiServer) write(line []byte) []byte {
	a.t.Helper()
	if _, err := a.log.Write(line); err != nil {
		a.t.Fatal(err)
	}
	return line
}

func (a *apiServer) eventOf(auditID, pad string) []byte {
	return a.write(fmt.Appendf(nil, `{"kind":"Event","apiVersion":"audit.k8s.io/v1","level":"Metadata","auditID":%q,"stage":"ResponseComplete","requestURI":"/api/v1/namespaces/default/configmaps","verb":"list","userAgent":%q,"stageTimestamp":%q}`+"\n",
		auditID, pad, time.Now().UTC().Format(microTime)))
}

func (a *apiServer) event() []byte {
	a.n++
	return a.eventOf(fmt.Sprintf("%08d", a.n), "kubectl")
}

func (a *apiServer) rotate() {
	a.t.Helper()
	time.Sleep(2 * time.Millisecond)
	if err := a.log.Rotate(); err != nil {
		a.t.Fatal(err)
	}
}

func (a *apiServer) inode() uint64 {
	a.t.Helper()
	info, err := os.Stat(a.path())
	if err != nil {
		a.t.Fatal(err)
	}
	return inode(info)
}

func (a *apiServer) backups() int {
	a.t.Helper()
	entries, err := os.ReadDir(a.dir)
	if err != nil {
		a.t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "audit-") && strings.HasSuffix(e.Name(), ".log") {
			n++
		}
	}
	return n
}

func (a *apiServer) newestBackup() string {
	a.t.Helper()
	entries, err := os.ReadDir(a.dir)
	if err != nil {
		a.t.Fatal(err)
	}
	newest := ""
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "audit-") && strings.HasSuffix(e.Name(), ".log") {
			newest = max(newest, e.Name())
		}
	}
	return newest
}

func (a *apiServer) keepsMaxBackups() {
	a.t.Helper()
	eventually(a.t, fmt.Sprintf("%d backups", maxBackups), func() bool { return a.backups() == maxBackups })
}

type output struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	gate    chan struct{}
	blocked chan struct{}
	fail    bool
}

func newOutput() *output { return &output{blocked: make(chan struct{}, 1)} }

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	gate := o.gate
	o.mu.Unlock()
	if gate != nil {
		select {
		case o.blocked <- struct{}{}:
		default:
		}
		<-gate
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.buf.Write(p)
	if o.fail {
		o.fail = false
		return len(p), errors.New("the container runtime went away")
	}
	return len(p), nil
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

func (o *output) block() {
	o.mu.Lock()
	o.gate = make(chan struct{})
	o.mu.Unlock()
}

func (o *output) waitBlocked(t *testing.T) {
	t.Helper()
	select {
	case <-o.blocked:
	case <-time.After(20 * time.Second):
		t.Fatal("the copier never wrote to its blocked output")
	}
}

func (o *output) release() {
	o.mu.Lock()
	close(o.gate)
	o.gate = nil
	o.mu.Unlock()
}

func (o *output) failNext() {
	o.mu.Lock()
	o.fail = true
	o.mu.Unlock()
}

type gapGate struct {
	out     *output
	mu      sync.Mutex
	gate    chan struct{}
	blocked chan struct{}
}

func newGapGate(out *output) *gapGate {
	return &gapGate{out: out, blocked: make(chan struct{}, 1)}
}

func (g *gapGate) Write(p []byte) (int, error) {
	g.mu.Lock()
	gate := g.gate
	g.mu.Unlock()
	if gate != nil && bytes.HasPrefix(p, []byte(gapPrefix)) {
		select {
		case g.blocked <- struct{}{}:
		default:
		}
		<-gate
	}
	return g.out.Write(p)
}

func (g *gapGate) block() {
	g.mu.Lock()
	g.gate = make(chan struct{})
	g.mu.Unlock()
}

func (g *gapGate) waitBlocked(t *testing.T) {
	t.Helper()
	select {
	case <-g.blocked:
	case <-time.After(20 * time.Second):
		t.Fatal("the copier never wrote a gap record to its blocked output")
	}
}

func (g *gapGate) release() {
	g.mu.Lock()
	close(g.gate)
	g.gate = nil
	g.mu.Unlock()
}

type running struct {
	c      *Copier
	cancel context.CancelFunc
	done   chan error
	once   sync.Once
	err    error
}

func start(t *testing.T, a *apiServer, out io.Writer) *running {
	t.Helper()
	return startEvery(t, a, out, testInterval)
}

func startEvery(t *testing.T, a *apiServer, out io.Writer, interval time.Duration) *running {
	t.Helper()
	c := New(a.path(), a.position(), out)
	c.interval = interval
	due, err := c.resume()
	if err != nil {
		t.Fatal(err)
	}
	return launch(t, c, func(ctx context.Context) error { return c.follow(ctx, due) })
}

func run(t *testing.T, a *apiServer, out io.Writer) *running {
	t.Helper()
	c := New(a.path(), a.position(), out)
	c.interval = testInterval
	return launch(t, c, c.Run)
}

func launch(t *testing.T, c *Copier, copying func(context.Context) error) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{c: c, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- copying(ctx) }()
	t.Cleanup(func() { _ = r.stop(t) })
	return r
}

func (r *running) wait(t *testing.T) error {
	t.Helper()
	r.once.Do(func() {
		select {
		case r.err = <-r.done:
		case <-time.After(30 * time.Second):
			r.err = errors.New("the copier did not stop")
			t.Error(r.err)
		}
	})
	return r.err
}

func (r *running) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	return r.wait(t)
}

func (r *running) recorded(t *testing.T, a *apiServer) {
	t.Helper()
	want, _, found, err := identifyPath(a.path())
	if !found || err != nil {
		t.Fatalf("the log file: found %t, %v", found, err)
	}
	eventually(t, "the log file recorded", func() bool {
		r.c.mu.Lock()
		defer r.c.mu.Unlock()
		return slices.ContainsFunc(r.c.seen, want.is)
	})
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func records(t *testing.T, out string) []string {
	t.Helper()
	var got []string
	for line := range strings.Lines(out) {
		if !strings.Contains(line, `"AuditGap"`) {
			got = append(got, line)
			continue
		}
		var g gapRecord
		if !strings.HasPrefix(line, gapPrefix) || !strings.HasSuffix(line, "}\n") || json.Unmarshal([]byte(line), &g) != nil || g.Message == "" {
			t.Errorf("a gap record that is not one line starting %s: %q", gapPrefix, line)
		}
		got = append(got, "gap "+g.Reason)
	}
	return got
}

func fileRemovedMessages(t *testing.T, out *output) []string {
	t.Helper()
	var messages []string
	for line := range strings.Lines(out.String()) {
		var g gapRecord
		if strings.HasPrefix(line, gapPrefix) && json.Unmarshal([]byte(line), &g) == nil && g.Reason == reasonFileRemoved {
			messages = append(messages, g.Message)
		}
	}
	return messages
}

func gapLines(out *output) []string {
	var lines []string
	for line := range strings.Lines(out.String()) {
		if strings.HasPrefix(line, gapPrefix) {
			lines = append(lines, line)
		}
	}
	return lines
}

func want(parts ...any) []string {
	var w []string
	for _, p := range parts {
		switch p := p.(type) {
		case string:
			w = append(w, p)
		case []byte:
			w = append(w, string(p))
		case [][]byte:
			for _, l := range p {
				w = append(w, string(l))
			}
		}
	}
	return w
}

func waitRecords(t *testing.T, out *output, w []string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		got := records(t, out.String())
		if slices.Equal(got, w) {
			return
		}
		if time.Now().After(deadline) || len(got) > len(w) {
			t.Fatalf("the copier wrote\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(w, "\n"))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func checkRecords(t *testing.T, out *output, w []string) {
	t.Helper()
	if got := records(t, out.String()); !slices.Equal(got, w) {
		t.Fatalf("the copier wrote\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(w, "\n"))
	}
}

func readPosition(t *testing.T, a *apiServer) position {
	t.Helper()
	data, err := os.ReadFile(a.position())
	if err != nil {
		t.Fatal(err)
	}
	var p position
	if err := json.Unmarshal(data, &p); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestAFirstStartOnAnEmptyDirectoryWritesNoGapRecord(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1, e2 := a.event(), a.event()
	waitRecords(t, out, want(e1, e2))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, out, want(e1, e2))
}

func TestAnEmptyLogFileAtStartWritesNoGapRecord(t *testing.T) {
	a := newAPIServer(t)
	if err := os.WriteFile(a.path(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	out := newOutput()
	r := start(t, a, out)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, out, want(e1))
}

func TestAStartWithoutAPositionWritesOneGapRecordAndCopiesEveryKeptFileOldestFirst(t *testing.T) {
	a := newAPIServer(t)
	e1, e2 := a.event(), a.event()
	a.rotate()
	e3 := a.event()
	a.rotate()
	e4 := a.event()
	out := newOutput()
	r := start(t, a, out)
	waitRecords(t, out, want("gap NoPosition", e1, e2, e3, e4))
	e5 := a.event()
	waitRecords(t, out, want("gap NoPosition", e1, e2, e3, e4, e5))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestARotationWhileItReadsLosesNothing(t *testing.T) {
	a := newAPIServer(t)
	a.log.MaxSize = 1
	out := newOutput()
	r := start(t, a, out)
	pad := strings.Repeat("p", 2000)
	var events [][]byte
	var last uint64
	for a.backups() < 2 {
		a.n++
		events = append(events, a.eventOf(fmt.Sprintf("%08d", a.n), pad))
		if ino := a.inode(); ino != last {
			r.recorded(t, a)
			last = ino
		}
	}
	events = append(events, a.event())
	waitRecords(t, out, want(events))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, out, want(events))
}

func TestAStdoutBlockedAcrossRotations(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rotations int
		lost      int
	}{
		{"exactly maxbackup + 1 rotations lose nothing", maxBackups + 1, 0},
		{"maxbackup + 2 rotations lose the file after the one it holds", maxBackups + 2, 1},
		{"maxbackup + 3 rotations lose the two files after the one it holds", maxBackups + 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPIServer(t)
			out := newOutput()
			r := start(t, a, out)
			e1 := a.event()
			waitRecords(t, out, want(e1))
			out.block()
			e2 := a.event()
			out.waitBlocked(t)
			var files [][]byte
			var backups []string
			for range tc.rotations {
				a.rotate()
				backups = append(backups, a.newestBackup())
				files = append(files, a.event())
				r.recorded(t, a)
			}
			a.keepsMaxBackups()
			out.release()
			w := want(e1, e2)
			if tc.lost > 0 {
				w = append(w, "gap FileRemoved")
			}
			w = append(w, want(files[tc.lost:])...)
			waitRecords(t, out, w)
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			checkRecords(t, out, w)
			var named []string
			switch tc.lost {
			case 0:
			case 1:
				named = []string{"removed 1 file, last seen as " + backups[1] + ", "}
			default:
				named = []string{fmt.Sprintf("removed %d files, last seen as %s, ", tc.lost, strings.Join(backups[1:1+tc.lost], ", "))}
			}
			if got := fileRemovedMessages(t, out); len(got) != len(named) || len(named) == 1 && !strings.Contains(got[0], named[0]) {
				t.Errorf("the gap record says %q, want it to name %q", got, named)
			}
		})
	}
}

func TestTwoRotationsWhileStoppedAndTwoOnResumingLoseNothing(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	e2 := a.event()
	a.rotate()
	e3 := a.event()
	a.rotate()
	e4 := a.event()
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want(e2, e3, e4))
	a.rotate()
	e5 := a.event()
	r.recorded(t, a)
	a.rotate()
	e6 := a.event()
	r.recorded(t, a)
	waitRecords(t, resumed, want(e2, e3, e4, e5, e6))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, resumed, want(e2, e3, e4, e5, e6))
}

func TestASavedFileRemovedWhileStoppedIsOneGapRecord(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rotations int
	}{
		{"exactly maxbackup + 1 rotations remove the saved file", maxBackups + 1},
		{"maxbackup + 2 rotations remove a file it never saw too", maxBackups + 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPIServer(t)
			out := newOutput()
			r := start(t, a, out)
			e1 := a.event()
			waitRecords(t, out, want(e1))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			a.event()
			var after [][]byte
			for range tc.rotations {
				a.rotate()
				after = append(after, a.event())
			}
			a.keepsMaxBackups()
			kept := after[tc.rotations-maxBackups-1:]
			resumed := newOutput()
			r = start(t, a, resumed)
			waitRecords(t, resumed, want("gap FileRemoved", kept))
			e := a.event()
			waitRecords(t, resumed, want("gap FileRemoved", kept, e))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			if got := fileRemovedMessages(t, resumed); len(got) != 1 || !strings.Contains(got[0], "removed at least 1 file, last seen as audit.log, ") {
				t.Errorf("the gap record says %q, want it to name the file it saw only as audit.log, and at least that one", got)
			}
		})
	}
}

func TestAReusedInodeIsToldApartByTheWholeFirstLine(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first func(a *apiServer) []byte
	}{
		{"a short first line", func(a *apiServer) []byte { return a.eventOf("reused", "kubectl") }},
		{"a first line whose field of 40 KiB comes before its timestamp", func(a *apiServer) []byte { return a.eventOf("reused", strings.Repeat("b", 40<<10)) }},
		{"a first line whose timestamp lies between two fields of 40 KiB", func(a *apiServer) []byte {
			return a.write(fmt.Appendf(nil, `{"kind":"Event","apiVersion":"audit.k8s.io/v1","level":"Metadata","auditID":"reused","userAgent":%q,"stageTimestamp":%q,"annotations":{"patch.webhook.admission.k8s.io/round_0_index_0":%q}}`+"\n",
				strings.Repeat("b", 40<<10), time.Now().UTC().Format(microTime), strings.Repeat("p", 40<<10)))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPIServer(t)
			out := newOutput()
			r := start(t, a, out)
			first := tc.first(a)
			e2, e3 := a.event(), a.event()
			waitRecords(t, out, want(first, e2, e3))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			_ = a.log.Close()
			if err := os.Remove(a.path()); err != nil {
				t.Fatal(err)
			}
			a.restart()
			again := tc.first(a)
			later := [][]byte{a.event(), a.event(), a.event(), a.event()}
			p := readPosition(t, a)
			p.Files[0].Inode = a.inode()
			data, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(a.position(), data, 0o600); err != nil {
				t.Fatal(err)
			}
			resumed := newOutput()
			r = start(t, a, resumed)
			waitRecords(t, resumed, want("gap FileRemoved", again, later))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestABackupEndingInACutLineIsOneGapRecordInItsPlace(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1 := a.event()
	a.write([]byte(cutLine))
	a.rotate()
	e2 := a.event()
	waitRecords(t, out, want(e1, "gap CutLine", e2))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, out, want(e1, "gap CutLine", e2))
}

func TestAFileRenamedBetweenTwoListingsIsCopied(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := startEvery(t, a, out, time.Second)
	e1 := a.event()
	a.rotate()
	e2 := a.event()
	waitRecords(t, out, want(e1, e2))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, out, want(e1, e2))
}

func TestAStopCopiesEveryFileToItsEndBeforeItReturns(t *testing.T) {
	t.Run("unread events across rotations and a cut line", func(t *testing.T) {
		a := newAPIServer(t)
		out := newOutput()
		r := start(t, a, out)
		e1 := a.event()
		waitRecords(t, out, want(e1))
		out.block()
		e2 := a.event()
		out.waitBlocked(t)
		a.rotate()
		e3 := a.event()
		r.recorded(t, a)
		a.rotate()
		e4 := a.event()
		a.write([]byte(cutLine))
		r.cancel()
		out.release()
		if err := r.wait(t); err != nil {
			t.Fatal(err)
		}
		checkRecords(t, out, want(e1, e2, e3, e4, "gap CutLine"))
	})
	t.Run("a log file holding only a cut line", func(t *testing.T) {
		a := newAPIServer(t)
		out := newOutput()
		r := start(t, a, out)
		e1 := a.event()
		waitRecords(t, out, want(e1))
		a.rotate()
		a.write([]byte(cutLine))
		if err := r.stop(t); err != nil {
			t.Fatal(err)
		}
		checkRecords(t, out, want(e1, "gap CutLine"))
	})
}

func TestACutPositionIsOneGapRecordAndEveryKeptFileFromTheOldest(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1, e2 := a.event(), a.event()
	waitRecords(t, out, want(e1, e2))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	a.rotate()
	e3 := a.event()
	data, err := os.ReadFile(a.position())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(a.position(), data[:len(data)/2], 0o600); err != nil {
		t.Fatal(err)
	}
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want("gap NoPosition", e1, e2, e3))
	e4 := a.event()
	waitRecords(t, resumed, want("gap NoPosition", e1, e2, e3, e4))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestAPositionPastItsFilesEndIsOneGapRecordAndThatFileFromItsEnd(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1, e2, e3 := a.event(), a.event(), a.event()
	waitRecords(t, out, want(e1, e2, e3))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	_ = a.log.Close()
	if err := os.Truncate(a.path(), int64(len(e1)+len(e2)/2)); err != nil {
		t.Fatal(err)
	}
	a.restart()
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want("gap PositionPastEnd"))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, resumed, want("gap PositionPastEnd"))
	again := newOutput()
	r = start(t, a, again)
	e4 := a.event()
	waitRecords(t, again, want(e4))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestARestartWhileTheNextFilesFirstWriteBlocksResumesThereWithoutAGapRecord(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	start(t, a, out)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	out.block()
	defer out.release()
	a.rotate()
	e2 := a.event()
	out.waitBlocked(t)
	var later [][]byte
	for range maxBackups {
		a.rotate()
		later = append(later, a.event())
	}
	a.keepsMaxBackups()
	resumed := newOutput()
	r := start(t, a, resumed)
	waitRecords(t, resumed, want(e2, later))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, resumed, want(e2, later))
}

func TestARestartWhileAFirstStartsFirstWriteBlocksResumesThereWithoutAGapRecord(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	start(t, a, out)
	out.block()
	defer out.release()
	e1 := a.event()
	out.waitBlocked(t)
	resumed := newOutput()
	r := start(t, a, resumed)
	e2 := a.event()
	waitRecords(t, resumed, want(e1, e2))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	checkRecords(t, resumed, want(e1, e2))
}

func TestARestartWhileTheGapRecordAfterAFileReadToItsEndBlocksNamesOnlyTheFilesRemoved(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	gaps := newGapGate(out)
	r := start(t, a, gaps)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	out.block()
	e2 := a.event()
	out.waitBlocked(t)
	var backups []string
	var files [][]byte
	for range maxBackups + 2 {
		a.rotate()
		backups = append(backups, a.newestBackup())
		files = append(files, a.event())
		r.recorded(t, a)
	}
	a.keepsMaxBackups()
	gaps.block()
	defer gaps.release()
	out.release()
	gaps.waitBlocked(t)
	checkRecords(t, out, want(e1, e2))
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want("gap FileRemoved", files[1:]))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if got := fileRemovedMessages(t, resumed); len(got) != 1 || !strings.Contains(got[0], "removed 1 file, last seen as "+backups[1]+", ") {
		t.Errorf("the gap record says %q, want it to name only %s, the file removed after %s, which was read to its end", got, backups[1], backups[0])
	}
}

func TestAGapRecordThatReachedItsOutputBeforeTheCopierStoppedIsWrittenAgainByteForByte(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	gaps := newGapGate(out)
	r := start(t, a, gaps)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	out.block()
	e2 := a.event()
	out.waitBlocked(t)
	var files [][]byte
	for range maxBackups + 2 {
		a.rotate()
		files = append(files, a.event())
		r.recorded(t, a)
	}
	a.keepsMaxBackups()
	gaps.block()
	out.release()
	gaps.waitBlocked(t)
	out.failNext()
	gaps.release()
	if err := r.wait(t); err == nil {
		t.Fatal("the copier went on past a gap record it could not write")
	}
	checkRecords(t, out, want(e1, e2, "gap FileRemoved"))
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want("gap FileRemoved", files[1:]))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if first, again := gapLines(out), gapLines(resumed); !slices.Equal(again, first) {
		t.Errorf("the restart wrote\n%s\nin place of\n%s", strings.Join(again, ""), strings.Join(first, ""))
	}
}

func TestARestartWhileTheGapRecordOfABackupsCutLineBlocksWritesThatRecordAndTheNextFileFromItsStart(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	gaps := newGapGate(out)
	r := start(t, a, gaps)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	gaps.block()
	defer gaps.release()
	a.write([]byte(cutLine))
	a.rotate()
	kept := [][]byte{a.event()}
	gaps.waitBlocked(t)
	if p := readPosition(t, a); p.Offset != 0 {
		t.Errorf("saved offset %d in %s while the gap record blocks, want 0, the next file's start", p.Offset, p.Files[0].Name)
	}
	for range maxBackups {
		a.rotate()
		kept = append(kept, a.event())
		r.recorded(t, a)
	}
	a.keepsMaxBackups()
	checkRecords(t, out, want(e1))
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want("gap CutLine", kept))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestARestartWhileTheGapRecordAfterANoPositionRecordBlocksWritesNoSecondNoPosition(t *testing.T) {
	a := newAPIServer(t)
	a.event()
	var backups []string
	var kept [][]byte
	for range maxBackups {
		a.rotate()
		backups = append(backups, a.newestBackup())
		kept = append(kept, a.event())
	}
	out := newOutput()
	gaps := newGapGate(out)
	out.block()
	r := run(t, a, gaps)
	out.waitBlocked(t)
	a.rotate()
	kept = append(kept, a.event())
	r.recorded(t, a)
	a.keepsMaxBackups()
	gaps.block()
	defer gaps.release()
	out.release()
	gaps.waitBlocked(t)
	checkRecords(t, out, want("gap NoPosition"))
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want("gap FileRemoved", kept))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if got := fileRemovedMessages(t, resumed); len(got) != 1 || !strings.Contains(got[0], "removed 1 file, last seen as "+backups[0]+", ") {
		t.Errorf("the gap record says %q, want it to name only %s, the oldest file kept when the copier started", got, backups[0])
	}
}

func TestARestartRightAfterAFileIsReadToItsEndResumesAtTheNextFilesStart(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	a.rotate()
	e2 := a.event()
	c := New(a.path(), a.position(), newOutput())
	if due, err := c.resume(); err != nil || due.Reason != "" {
		t.Fatalf("resumed with %+v, %v", due, err)
	}
	if err := c.finish(); err != nil {
		t.Fatal(err)
	}
	var later [][]byte
	for range maxBackups {
		a.rotate()
		later = append(later, a.event())
	}
	a.keepsMaxBackups()
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want(e2, later))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestAFirstGapRecordThatBlocksHidesNoRotation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		before  func(t *testing.T, a *apiServer) []string
		removed string
	}{
		{"no position", func(t *testing.T, a *apiServer) []string {
			a.event()
			for range maxBackups {
				a.rotate()
				a.event()
			}
			return want("gap NoPosition")
		}, "6 files"},
		{"its saved file removed", func(t *testing.T, a *apiServer) []string {
			out := newOutput()
			r := start(t, a, out)
			e1 := a.event()
			waitRecords(t, out, want(e1))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			a.event()
			var after [][]byte
			for range maxBackups + 1 {
				a.rotate()
				after = append(after, a.event())
			}
			a.keepsMaxBackups()
			return want("gap FileRemoved", after[0])
		}, "5 files"},
		{"its file's tail lost", func(t *testing.T, a *apiServer) []string {
			out := newOutput()
			r := start(t, a, out)
			e1, e2 := a.event(), a.event()
			waitRecords(t, out, want(e1, e2))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			_ = a.log.Close()
			if err := os.Truncate(a.path(), int64(len(e1)+len(e2)/2)); err != nil {
				t.Fatal(err)
			}
			a.restart()
			return want("gap PositionPastEnd")
		}, "1 file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPIServer(t)
			before := tc.before(t, a)
			out := newOutput()
			out.block()
			r := run(t, a, out)
			out.waitBlocked(t)
			var files [][]byte
			for range maxBackups + 2 {
				a.rotate()
				files = append(files, a.event())
				r.recorded(t, a)
			}
			a.keepsMaxBackups()
			out.release()
			w := slices.Concat(before, want("gap FileRemoved", files[1:]))
			waitRecords(t, out, w)
			e := a.event()
			waitRecords(t, out, slices.Concat(w, want(e)))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			if got := fileRemovedMessages(t, out); !strings.Contains(got[len(got)-1], "rotation removed "+tc.removed+", ") {
				t.Errorf("the gap records say %q, want the last to count the %s removed while the first blocked", got, tc.removed)
			}
		})
	}
}

func TestAGapRecordWhoseWriteFailedIsWrittenAgainOnRestart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
		lose   func(t *testing.T, a *apiServer, e1, e2 []byte) [][]byte
	}{
		{"its saved file removed", "gap FileRemoved", func(t *testing.T, a *apiServer, _, _ []byte) [][]byte {
			a.event()
			var after [][]byte
			for range maxBackups + 1 {
				a.rotate()
				after = append(after, a.event())
			}
			a.keepsMaxBackups()
			return after
		}},
		{"its file's tail lost inside a line", "gap PositionPastEnd", func(t *testing.T, a *apiServer, e1, e2 []byte) [][]byte {
			_ = a.log.Close()
			if err := os.Truncate(a.path(), int64(len(e1)+len(e2)-1)); err != nil {
				t.Fatal(err)
			}
			a.restart()
			return nil
		}},
		{"its file's tail lost at a line's end", "gap PositionPastEnd", func(t *testing.T, a *apiServer, e1, _ []byte) [][]byte {
			_ = a.log.Close()
			if err := os.Truncate(a.path(), int64(len(e1))); err != nil {
				t.Fatal(err)
			}
			a.restart()
			return nil
		}},
		{"a backup ending in a cut line", "gap CutLine", func(t *testing.T, a *apiServer, _, _ []byte) [][]byte {
			a.write([]byte(cutLine))
			a.rotate()
			return [][]byte{a.event()}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPIServer(t)
			out := newOutput()
			r := start(t, a, out)
			e1, e2 := a.event(), a.event()
			waitRecords(t, out, want(e1, e2))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			kept := tc.lose(t, a, e1, e2)
			failed := newOutput()
			failed.failNext()
			if err := run(t, a, failed).wait(t); err == nil {
				t.Fatal("the copier went on past a gap record it could not write")
			}
			checkRecords(t, failed, want(tc.reason))
			later := [][]byte{a.event(), a.event(), a.event()}
			resumed := newOutput()
			r = start(t, a, resumed)
			waitRecords(t, resumed, want(tc.reason, kept, later))
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestARestartWritesTheGapRecordItFindsSavedBeforeTheOneItFindsItself(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1, e2 := a.event(), a.event()
	waitRecords(t, out, want(e1, e2))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	_ = a.log.Close()
	if err := os.Truncate(a.path(), int64(len(e1))); err != nil {
		t.Fatal(err)
	}
	a.restart()
	failed := newOutput()
	failed.failNext()
	if err := run(t, a, failed).wait(t); err == nil {
		t.Fatal("the copier went on past a gap record it could not write")
	}
	checkRecords(t, failed, want("gap PositionPastEnd"))
	a.event()
	var after [][]byte
	for range maxBackups + 1 {
		a.rotate()
		after = append(after, a.event())
	}
	a.keepsMaxBackups()
	failed = newOutput()
	failed.failNext()
	if err := run(t, a, failed).wait(t); err == nil {
		t.Fatal("the copier went on past a gap record it could not write")
	}
	checkRecords(t, failed, want("gap PositionPastEnd"))
	resumed := newOutput()
	r = start(t, a, resumed)
	waitRecords(t, resumed, want("gap PositionPastEnd", "gap FileRemoved", after))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestALineIsCopiedByteForByteWhateverItHolds(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	lines := [][]byte{
		a.write([]byte(`{"kind":"Event","apiVersion":"audit.k8s.io/v1","auditID":"deep","requestObject":` + strings.Repeat("[", 10000) + strings.Repeat("]", 10000) + "}\n")),
		a.write([]byte("{\"kind\":\"Event\",\"apiVersion\":\"audit.k8s.io/v1\",\"auditID\":\"utf8\",\"requestObject\":{\"data\":{\"k\":\"\xff\xfe\"}}}\n")),
		a.write([]byte(`{"kind":"Event","apiVersion":"audit.k8s.io/v1","auditID":"repeated","requestObject":{"data":{"k":"a","k":"b"}}}` + "\n")),
		a.eventOf("long", strings.Repeat("l", 1<<20)),
		a.event(),
	}
	whole := bytes.Join(lines, nil)
	eventually(t, "every line", func() bool { return len(out.String()) >= len(whole) })
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != string(whole) {
		t.Fatalf("the copier wrote %d bytes that differ from the %d it read", len(got), len(whole))
	}
}

func TestAFailedSaveLeavesCopyingGoingOn(t *testing.T) {
	a := newAPIServer(t)
	aside := a.position() + ".tmp"
	if err := os.Mkdir(aside, 0o700); err != nil {
		t.Fatal(err)
	}
	out := newOutput()
	r := start(t, a, out)
	e1, e2 := a.event(), a.event()
	waitRecords(t, out, want(e1, e2))
	if _, err := os.Stat(a.position()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a position was saved while saves fail: %v", err)
	}
	if err := os.Remove(aside); err != nil {
		t.Fatal(err)
	}
	e3 := a.event()
	waitRecords(t, out, want(e1, e2, e3))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	resumed := newOutput()
	r = start(t, a, resumed)
	e4 := a.event()
	waitRecords(t, resumed, want(e4))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestARestartResumesFromItsPositionRepeatingAtMostItsLastWrite(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	out.failNext()
	e2 := a.event()
	if err := r.wait(t); err == nil {
		t.Fatal("the copier went on past a write that failed")
	}
	checkRecords(t, out, want(e1, e2))

	resumed := newOutput()
	r = start(t, a, resumed)
	e3 := a.event()
	waitRecords(t, resumed, want(e2, e3))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}

	again := newOutput()
	r = start(t, a, again)
	e4 := a.event()
	waitRecords(t, again, want(e4))
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestEachSaveReplacesThePositionWhole(t *testing.T) {
	a := newAPIServer(t)
	out := newOutput()
	r := start(t, a, out)
	e1 := a.event()
	waitRecords(t, out, want(e1))
	eventually(t, "a position", func() bool { _, err := os.Stat(a.position()); return err == nil })
	held, err := os.Open(a.position())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	before, err := io.ReadAll(held)
	if err != nil {
		t.Fatal(err)
	}
	e2 := a.event()
	waitRecords(t, out, want(e1, e2))
	eventually(t, "a new position", func() bool {
		now, err := os.ReadFile(a.position())
		return err == nil && !bytes.Equal(now, before)
	})
	after, err := io.ReadAll(io.NewSectionReader(held, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, before) {
		t.Fatalf("the saved position changed in place: %s, then %s", before, after)
	}
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestTwoFilesAreOneOnlyWhenTheirInodeAndTheHashOfTheirFirstLineAreBothTheSame(t *testing.T) {
	for _, c := range []struct {
		name string
		a, b file
		want bool
	}{
		{"the same inode and first line", file{Inode: 7, Fingerprint: "a"}, file{Inode: 7, Fingerprint: "a"}, true},
		{"the same inode under another name", file{Inode: 7, Fingerprint: "a", Name: "audit.log"}, file{Inode: 7, Fingerprint: "a", Name: "audit-2026-12-14T10-00-00.000.log"}, true},
		{"the same inode and another first line", file{Inode: 7, Fingerprint: "a"}, file{Inode: 7, Fingerprint: "b"}, false},
		{"another inode and the same first line", file{Inode: 7, Fingerprint: "a"}, file{Inode: 8, Fingerprint: "a"}, false},
	} {
		if got := c.a.is(c.b); got != c.want {
			t.Errorf("%s: is says %t, want %t", c.name, got, c.want)
		}
	}
}

func TestAFileThatAnotherFollowsIsReadToItsEndPastTheBufferBeforeTheNextBegins(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	var content strings.Builder
	for i := range 3 {
		fmt.Fprintf(&content, `{"auditID":"%d","pad":%q}`+"\n", i, strings.Repeat("x", readSize/2))
	}
	if err := os.WriteFile(path, []byte(content.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	id, _, _, err := identifyPath(path)
	if err != nil {
		t.Fatal(err)
	}
	out := newOutput()
	c := New(path, filepath.Join(dir, "position.json"), out)
	c.held, c.seen = held, []file{id, {Inode: id.Inode + 1, Fingerprint: "next"}}
	if err := c.finish(); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != content.String() {
		t.Errorf("finish wrote %d bytes of a file of %d bytes, with %d gap records", len(got), content.Len(), len(gapLines(out)))
	}
}

func TestAFileThatHasTwoNamesIsFoundUnderTheLogFilesNameBeforeAnyBackups(t *testing.T) {
	a := newAPIServer(t)
	a.event()
	if err := os.Link(a.path(), filepath.Join(a.dir, "audit-2026-12-14T10-00-00.000.log")); err != nil {
		t.Fatal(err)
	}
	id, _, _, err := identifyPath(a.path())
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(a.path(), a.position(), newOutput()).find(id)
	if err != nil || f == nil {
		t.Fatalf("find returned %v and %v, want the file", f, err)
	}
	defer func() { _ = f.Close() }()
	if f.Name() != a.path() {
		t.Errorf("find opened the file as %s, want %s: it looks at the backups first, and a rotation between the two looks hides the file", f.Name(), a.path())
	}
}

func TestAListingThatBeginsAtTheLogFileOrABackupNeverLeavesItOutWhateverRotatesWhileItRuns(t *testing.T) {
	const backups, rotations = 300, 300
	dir := t.TempDir()
	c := New(filepath.Join(dir, "audit.log"), filepath.Join(dir, "position.json"), newOutput())
	first := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	backup := func(i int) string {
		return filepath.Join(dir, "audit-"+first.Add(time.Duration(i)*time.Millisecond).Format(backupTime)+".log")
	}
	line := func(i int) []byte { return fmt.Appendf(nil, `{"generation":%d}`+"\n", i) }
	fingerprints := make([]string, backups+rotations+1)
	for i := range fingerprints {
		sum := sha256.Sum256(line(i))
		fingerprints[i] = hex.EncodeToString(sum[:])
	}
	for i := range backups {
		if err := os.WriteFile(backup(i), line(i), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(c.file, line(backups), 0o600); err != nil {
		t.Fatal(err)
	}
	var rotated, listings, leftOut, firstLeftOut atomic.Int64
	var stop atomic.Bool
	var listing sync.WaitGroup
	listing.Go(func() {
		for !stop.Load() {
			current := int(rotated.Load()) + backups
			got, err := c.kept(false)
			if err != nil {
				t.Error(err)
				return
			}
			listings.Add(1)
			for i := 0; i <= current; i++ {
				if !slices.ContainsFunc(got, func(f file) bool { return f.Fingerprint == fingerprints[i] }) {
					if leftOut.Add(1) == 1 {
						firstLeftOut.Store(int64(i))
					}
					break
				}
			}
		}
	})
	next := filepath.Join(dir, "next.tmp")
	for i := backups; i < backups+rotations; i++ {
		if err := os.WriteFile(next, line(i+1), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(c.file, backup(i)); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(next, c.file); err != nil {
			t.Fatal(err)
		}
		rotated.Add(1)
	}
	stop.Store(true)
	listing.Wait()
	if n := leftOut.Load(); n > 0 {
		t.Errorf("%d of %d listings left out a file that was the log file or a backup when they began, the first of them number %d: a rotation while kept ran hid it, since it lists the backups before it looks at the log file", n, listings.Load(), firstLeftOut.Load())
	}
}
