// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sys/unix"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	// room is what a trial takes beside the save: two files of etcd's log, of 64 MB each, and as much again for a database that grows
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/wal/wal.go#L55).
	room = 256_000_000
	// ahead is how far above every revision that was given out the new cluster begins, so that no client takes its past for its future.
	ahead = 1_000_000_000
)

var errLong = errors.New("the trial took longer than an hour")

// failure is the last trial that failed, and stands until its word is another or gone.
type failure struct {
	id, why string
}

// fetched says whether the agent has put the save of the word on the claim, and gives the page a state.
func (h *Helper) fetched(page *etcdpage.Page) bool {
	id := h.seen.word.ID
	file := filepath.Join(h.claim(), etcdpage.FetchDir, id)
	page.State, page.Waits = etcdpage.StateFailed, otherWord
	if h.failed.id == id {
		page.Failed = h.failed.why
		return false
	}
	why, err := os.ReadFile(file + etcdpage.FailedSuffix)
	if err == nil {
		page.Failed = "the download of the save: " + cut(string(why))
		return false
	}
	if errors.Is(err, fs.ErrNotExist) {
		_, err = os.Stat(file + etcdpage.SaveSuffix)
	}
	switch {
	case err == nil:
		page.State, page.Waits = etcdpage.StateTrying, "the room for the trial"
		return true
	case errors.Is(err, fs.ErrNotExist):
		page.State, page.Waits = etcdpage.StateTrying, "the download of the save"
	default:
		page.Failed, page.Waits = err.Error(), person
	}
	return false
}

// try runs the word's trial until it has ended, or the word is another or gone, and its error ends the helper.
func (h *Helper) try(told context.Context, broken <-chan error, word *etcdpage.Word) error {
	ctx, cancel := context.WithCancel(told)
	defer cancel()
	var failed error
	page, ended := h.current(), make(chan struct{})
	go func() {
		defer close(ended)
		failed = h.bounded(ctx, word, func(step string) {
			page.Waits = step
			h.say(page)
		})
	}()
	for {
		select {
		case <-ended:
			if failed != nil && ctx.Err() == nil {
				h.failed = failure{id: word.ID, why: failed.Error()}
			}
			return nil
		case fault := <-broken:
			cancel()
			<-ended
			return fault
		case <-time.After(h.times.hurry):
			if h.readWord() == nil && h.seen.id != word.ID {
				cancel()
				<-ended
				return nil
			}
		}
	}
}

func (h *Helper) bounded(ctx context.Context, word *etcdpage.Word, says func(step string)) error {
	// @todo: a trial is ended by its length, until a sign of its work can tell one that hangs from a long one (todo.md).
	ctx, cancel := context.WithTimeoutCause(ctx, h.times.trial, errLong)
	defer cancel()
	err := h.trySave(ctx, word, says)
	if err != nil && errors.Is(context.Cause(ctx), errLong) {
		return errLong
	}
	return err
}

// trySave restores the save beside etcd's directory, counts its keys in an etcd of the trial's own, and writes the facts.
func (h *Helper) trySave(ctx context.Context, word *etcdpage.Word, says func(step string)) error {
	began, dir := time.Now(), h.trial(word.ID)
	save := filepath.Join(h.claim(), etcdpage.FetchDir, word.ID+etcdpage.SaveSuffix)
	target, cluster := filepath.Join(dir, restored), word.Cluster(h.cfg.ControlPlane, h.peer)
	if err := h.fits(save); err != nil {
		return err
	}
	if err := endsIn(save, word.SHA256); err != nil {
		return err
	}
	step := "the revision of the save"
	says(step)
	revision, err := h.revision(ctx, step, save)
	if err != nil {
		return err
	}
	highest := max(word.Above, revision)
	if highest > math.MaxInt64-ahead {
		return fmt.Errorf("etcd has no revision %d above %d", ahead, highest)
	}
	tried := etcdpage.Trial{Cluster: cluster, Revision: revision, Bump: highest + ahead - revision}
	if err := errors.Join(os.Mkdir(dir, 0o700), flush(h.claim())); err != nil {
		return err
	}
	step = "the restore of the save"
	says(step)
	if _, err := h.program(ctx, step, filepath.Join(filepath.Dir(h.cfg.Etcd[0]), "etcdutl"),
		"snapshot", "restore", save, "--data-dir="+target, "--name="+h.name, "--initial-cluster="+h.name+"="+h.peer,
		"--initial-advertise-peer-urls="+h.peer, "--initial-cluster-token="+word.Token(h.cfg.ControlPlane),
		fmt.Sprintf("--bump-revision=%d", tried.Bump), "--mark-compacted"); err != nil {
		return err
	}
	if err := of(cluster, filepath.Join(target, "member", "wal")); err != nil {
		return err
	}
	says("the number of keys")
	if tried.Keys, err = h.count(ctx, target, cluster, says); err != nil {
		return err
	}
	says("what was restored to be on the disk")
	if err := flushAll(ctx, target); err != nil {
		return err
	}
	tried.Took = int64(math.Ceil(time.Since(began).Seconds()))
	return write(dir, factsFile, facts{ID: word.ID, Tried: tried})
}

func (h *Helper) fits(save string) error {
	file, err := os.Stat(save)
	if err != nil {
		return err
	}
	free, err := h.free(h.claim())
	if err != nil {
		return fmt.Errorf("the free room of the volume: %w", err)
	}
	if needs := uint64(file.Size()) + room; free < needs {
		return fmt.Errorf("the volume lacks %d bytes of the %d that the trial takes", needs-free, needs)
	}
	return nil
}

// free is what a writer without privileges has left.
func free(dir string) (uint64, error) {
	var of unix.Statfs_t
	if err := unix.Statfs(dir, &of); err != nil {
		return 0, err
	}
	return of.Bavail * uint64(of.Bsize), nil
}

// endsIn holds the SHA-256 that etcd puts at the end of a save against the word's, and the restore holds the save against it
// (https://github.com/etcd-io/etcd/blob/v3.7.5/etcdutl/snapshot/v3_snapshot.go#L436-L505).
func endsIn(save, sum string) error {
	if sum == "" {
		return nil
	}
	f, err := os.Open(save)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	file, err := f.Stat()
	if err != nil {
		return err
	}
	end, err := io.ReadAll(io.NewSectionReader(f, max(0, file.Size()-32), 32))
	if err != nil {
		return err
	}
	if got := hex.EncodeToString(end); got != sum {
		return fmt.Errorf("the save ends in the SHA-256 %s, and the word names %s", got, sum)
	}
	return nil
}

func (h *Helper) revision(ctx context.Context, step, file string) (int64, error) {
	self, err := os.Executable()
	if err != nil {
		return 0, err
	}
	out, err := h.program(ctx, step, self, "revision", file)
	if err != nil {
		return 0, err
	}
	var found database
	if err := json.Unmarshal(out, &found); err != nil {
		return 0, fmt.Errorf("%s: %w", step, err)
	}
	return found.Revision, nil
}

func of(cluster etcdpage.ID, dir string) error {
	owner, err := ownerOf(dir)
	if err != nil {
		return err
	}
	if owner == nil {
		return errors.New("the restored log holds no data")
	}
	if owner.cluster != cluster {
		return fmt.Errorf("the restored data is of the cluster %s, and the word makes %s", owner.cluster, cluster)
	}
	return nil
}

// count runs an etcd of the trial's own on data, which ends before it returns.
func (h *Helper) count(ctx context.Context, data string, cluster etcdpage.ID, says func(step string)) (int64, error) {
	// With a log etcd takes its member and its cluster from there, so the peer address changes nothing
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/bootstrap.go#L494-L502).
	args := []string{
		"--name=" + h.name, "--data-dir=" + data,
		"--listen-client-urls=" + h.clients.String(), "--advertise-client-urls=" + h.clients.String(), "--listen-peer-urls=" + h.peers.String(),
		"--initial-advertise-peer-urls=" + h.peer, existing,
	}
	if h.quota != "" {
		args = append(args, "--quota-backend-bytes="+h.quota)
	}
	etcd, said := h.command(ctx, h.cfg.Etcd[0], args...)
	if err := etcd.Start(); err != nil {
		return 0, err
	}
	var end error
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		end = etcd.Wait()
	}()
	for {
		answer, err := h.keys(ctx)
		if err == nil {
			says("the end of the trial's etcd")
			// etcd closes its files and ends itself by this very signal, for which it has no handler before it serves
			// (https://github.com/etcd-io/etcd/blob/v3.7.5/pkg/osutil/interrupt_unix.go#L50-L77).
			_ = etcd.Process.Signal(syscall.SIGTERM)
			<-ended
			if status, _ := etcd.ProcessState.Sys().(syscall.WaitStatus); end != nil && status.Signal() != syscall.SIGTERM {
				return 0, said.of("the end of the trial's etcd", end)
			}
			if got := etcdpage.ID(answer.Header.GetClusterId()); got != cluster {
				return 0, fmt.Errorf("an etcd of the cluster %s answers, and the word makes %s", got, cluster)
			}
			if answer.Count == 0 {
				return 0, errors.New("the restored database holds no key")
			}
			return answer.Count, nil
		}
		select {
		case <-ended:
			return 0, said.of("etcd on what was restored", end)
		case <-time.After(h.times.hurry):
		}
	}
}

func (h *Helper) keys(ctx context.Context) (*clientv3.GetResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, h.times.keys)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", h.clients.Host)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	client, err := over(conn, h.clients, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Close() }()
	return client.Get(ctx, "\x00", clientv3.WithFromKey(), clientv3.WithCountOnly())
}

func flushAll(ctx context.Context, dir string) error {
	return filepath.WalkDir(dir, func(file string, _ fs.DirEntry, err error) error {
		if err := errors.Join(err, ctx.Err()); err != nil {
			return err
		}
		return flush(file)
	})
}

func (h *Helper) program(ctx context.Context, step, name string, args ...string) ([]byte, error) {
	cmd, said := h.command(ctx, name, args...)
	var out bytes.Buffer
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return nil, said.of(step, err)
	}
	return out.Bytes(), nil
}

// command is killed once ctx is done.
func (h *Helper) command(ctx context.Context, name string, args ...string) (*exec.Cmd, *lastWords) {
	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // G204: the command line is the helper's own
	// etcd takes a flag that its command line lacks from such a variable
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/pkg/flags/flag.go#L27-L47).
	cmd.Env = slices.DeleteFunc(os.Environ(), func(variable string) bool { return strings.HasPrefix(variable, "ETCD_") })
	said := &lastWords{to: h.stderr}
	cmd.Stdout, cmd.Stderr = said, said
	return cmd, said
}

// lastWords passes on what a program writes, and keeps what it says of its own end.
type lastWords struct {
	to io.Writer
	// line has no end yet.
	line string
	// plain is the last line of an error or a panic, and logged the last message of a log at a level that ends a program.
	plain, logged string
}

func (w *lastWords) Write(p []byte) (int, error) {
	_, _ = w.to.Write(p)
	lines := strings.Split(w.line+string(p), "\n")
	w.line = lines[len(lines)-1]
	for _, line := range lines[:len(lines)-1] {
		w.keep(line)
	}
	return len(p), nil
}

func (w *lastWords) keep(line string) {
	if strings.HasPrefix(line, "Error: ") || strings.HasPrefix(line, "panic: ") {
		w.plain = line
		return
	}
	var entry struct{ Level, Msg, Error string }
	if json.Unmarshal([]byte(line), &entry) != nil || entry.Level != "fatal" && entry.Level != "panic" {
		return
	}
	w.logged = entry.Msg
	if entry.Error != "" {
		w.logged += ": " + entry.Error
	}
}

// of is the error of a program that ended with err at a step.
func (w *lastWords) of(step string, err error) error {
	w.keep(w.line)
	switch {
	case w.plain != "":
		return fmt.Errorf("%s: %s", step, cut(w.plain))
	case w.logged != "":
		return fmt.Errorf("%s: %s", step, cut(w.logged))
	case err == nil:
		return fmt.Errorf("%s: it ended by itself", step)
	}
	return fmt.Errorf("%s: %w", step, err)
}

func cut(text string) string {
	const most = 300
	letters := []rune(text)
	if len(letters) <= most {
		return text
	}
	return string(letters[:most]) + "…"
}

func loopback(port int) *url.URL {
	return &url.URL{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", port)}
}
