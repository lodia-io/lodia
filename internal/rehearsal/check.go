// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"k8s.io/apimachinery/pkg/types"

	"go.lodia.io/lodia/internal/restore"
)

const (
	// Two pages are in memory at once, and a value can have 1.5 MiB.
	comparePage    = 16
	requestTimeout = time.Minute
	examples       = 3
)

type checkFlags struct {
	data, markKey, markValue string
	quota                    int64
	live, cacert, cert, key  string
	cleanup                  bool
}

// check starts the copy's etcd and judges what came back (docs/decisions/rehearse-a-restore.md).
func (p program) check(ctx context.Context, args []string) (int, string) {
	f := checkFlags{}
	flags := flag.NewFlagSet("check", flag.ContinueOnError)
	flags.SetOutput(p.stderr)
	flags.StringVar(&f.data, "data", "", "the restored data directory")
	flags.Int64Var(&f.quota, "quota", 0, "the quota of the copy's etcd in bytes")
	flags.StringVar(&f.markKey, "mark-key", "", "the key that has to come back")
	flags.StringVar(&f.markValue, "mark-value", "", "its value")
	flags.StringVar(&f.live, "live", "", "the live etcd to compare the copy with")
	flags.StringVar(&f.cacert, "cacert", "", "the CA of the live etcd")
	flags.StringVar(&f.cert, "cert", "", "the client certificate for the live etcd")
	flags.StringVar(&f.key, "key", "", "its key")
	flags.BoolVar(&f.cleanup, "restore-cleanup", false, "run the restore's cleanup on the copy")
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 || f.data == "" || f.quota <= 0 || f.markKey == "" || f.markValue == "" ||
		(f.cacert != "" || f.cert != "" || f.key != "") && (f.live == "" || f.cacert == "" || f.cert == "" || f.key == "") {
		return exitNoAnswer, usage
	}
	// etcd would start empty on a directory that holds nothing.
	if restored, err := filled(f.data); err != nil || !restored {
		return exitNoAnswer, fmt.Sprintf("nothing is restored in %s: %v", f.data, err)
	}
	child, err := p.startEtcd(ctx, f.data, f.quota)
	if err != nil {
		return exitNoAnswer, err.Error()
	}
	code, words := p.judge(ctx, child, f)
	child.stop()
	return code, words
}

type etcdProcess struct {
	cmd  *exec.Cmd
	log  *lines
	done chan struct{}
	err  error
}

func (p program) startEtcd(ctx context.Context, data string, quota int64) (*etcdProcess, error) {
	cmd := exec.CommandContext(ctx, p.etcd, //nolint:gosec // G204: etcd of the image, with the flags of the copy
		"--data-dir="+data,
		"--listen-client-urls="+p.client,
		"--advertise-client-urls="+p.client,
		"--listen-peer-urls="+p.peer,
		"--listen-metrics-urls="+p.metrics,
		"--name=rehearsal",
		"--initial-cluster=rehearsal="+p.peer,
		"--initial-advertise-peer-urls="+p.peer,
		"--quota-backend-bytes="+strconv.FormatInt(quota, 10),
	)
	e := &etcdProcess{cmd: cmd, log: &lines{}, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = io.MultiWriter(p.stderr, e.log), io.MultiWriter(p.stderr, e.log)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = stopWithin
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start etcd: %w", err)
	}
	go func() {
		e.err = cmd.Wait()
		close(e.done)
	}()
	return e, nil
}

func (e *etcdProcess) gone() bool {
	select {
	case <-e.done:
		return true
	default:
		return false
	}
}

func (e *etcdProcess) ended() (int, string) {
	words := fmt.Sprintf("the restored etcd ended: %v: %s", e.err, e.log.fatal())
	if killed(e.err) {
		return exitNoAnswer, words + "; a signal that Lodia did not send says nothing of the copy"
	}
	return exitNoStart, words
}

func (e *etcdProcess) stop() {
	if !e.gone() {
		_ = e.cmd.Process.Signal(syscall.SIGTERM)
	}
	select {
	case <-e.done:
	case <-time.After(stopWithin):
		_ = e.cmd.Process.Kill()
		<-e.done
	}
}

func (p program) judge(ctx context.Context, child *etcdProcess, f checkFlags) (int, string) {
	copied, err := dial(p.client, "", "", "")
	if err != nil {
		return exitNoAnswer, err.Error()
	}
	defer func() { _ = copied.Close() }()
	mark, err := p.awaitMark(ctx, child, copied, f.markKey)
	switch {
	case ctx.Err() != nil:
		return exitNoAnswer, "stopped while the restored etcd started"
	case child.gone():
		return child.ended()
	case err != nil:
		return exitNoStart, err.Error()
	}
	lost := f.lost(mark)
	if lost != "" && f.live == "" {
		return exitFailed, lost
	}
	var words []string
	if lost == "" {
		words = append(words, fmt.Sprintf("the mark came back at revision %d", mark.Kvs[0].GetModRevision()))
	}
	// A request to an etcd that has ended waits for a ready connection until its timeout, so the steps end with the copy's etcd
	// (https://github.com/etcd-io/etcd/blob/client/v3.7.4/client/v3/options.go#L26-L29).
	// A step cut so returns an error, which the copy's end then outranks below, and never a lost key or a refused cleanup.
	alive, cut := context.WithCancel(ctx)
	defer cut()
	go func() {
		select {
		case <-child.done:
			cut()
		case <-alive.Done():
		}
	}()
	steps := []func() (int, string){}
	if f.live != "" {
		steps = append(steps, func() (int, string) { return compareWithLive(alive, copied, f, mark, lost) })
	}
	if f.cleanup {
		steps = append(steps, func() (int, string) { return cleanUp(alive, copied, f.markValue) })
	}
	for _, step := range steps {
		code, said := step()
		switch {
		case code == 0:
			words = append(words, said)
			continue
		case code == exitFailed:
			return code, said
		case ctx.Err() != nil:
			return exitNoAnswer, "stopped: " + said
		case child.gone():
			return child.ended()
		}
		return code, said
	}
	return 0, strings.Join(words, "; ")
}

func (f checkFlags) lost(mark *clientv3.GetResponse) string {
	switch {
	case len(mark.Kvs) == 0:
		return fmt.Sprintf("the mark %s did not come back: the copy ends at revision %d", f.markKey, mark.Header.GetRevision())
	case string(mark.Kvs[0].GetValue()) != f.markValue:
		return fmt.Sprintf("the mark %s came back with %q, not %q", f.markKey, mark.Kvs[0].GetValue(), f.markValue)
	}
	return ""
}

func (p program) awaitMark(ctx context.Context, child *etcdProcess, copied *clientv3.Client, key string) (*clientv3.GetResponse, error) {
	deadline := time.Now().Add(p.startWithin)
	for {
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		mark, err := copied.Get(attempt, key)
		cancel()
		if err == nil {
			return mark, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("the restored etcd did not answer within %s: %w", p.startWithin, err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-child.done:
			return nil, err
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func compareWithLive(ctx context.Context, copied *clientv3.Client, f checkFlags, mark *clientv3.GetResponse, lost string) (int, string) {
	live, err := dial(f.live, f.cacert, f.cert, f.key)
	if err != nil {
		return exitNoAnswer, "the live etcd: " + err.Error()
	}
	defer func() { _ = live.Close() }()
	return against(ctx, copied, live, f, mark, lost)
}

func against(ctx context.Context, copied, live clientv3.KV, f checkFlags, mark *clientv3.GetResponse, lost string) (int, string) {
	at, err := f.held(ctx, live)
	switch {
	case err != nil:
		return exitNoAnswer, err.Error()
	// An etcd whose volume was lost after the mark came back without it, and its snapshots are not to blame.
	case at == 0:
		return exitNoAnswer, fmt.Sprintf("the live etcd does not hold the mark %s with %q, so it says nothing of the copy", f.markKey, f.markValue)
	case lost != "":
		return exitFailed, lost
	}
	revision := mark.Kvs[0].GetModRevision()
	if at != revision {
		return exitNoAnswer, fmt.Sprintf("the live etcd holds the mark %s at revision %d and the copy at %d, so it says nothing of the copy", f.markKey, at, revision)
	}
	c, err := compare(ctx, copied, live, revision)
	if err != nil {
		return exitNoAnswer, err.Error()
	}
	if c.lost > 0 {
		at, err := f.held(ctx, live)
		switch {
		case err != nil:
			return exitNoAnswer, err.Error()
		case at != revision:
			return exitNoAnswer, fmt.Sprintf("the live etcd lost the mark %s while it was compared", f.markKey)
		}
		return exitFailed, fmt.Sprintf("%d keys of the live etcd did not come back as they were at revision %d: %s", c.lost, revision, strings.Join(c.examples, "; "))
	}
	return 0, fmt.Sprintf("%d keys equal, %d changed and %d created since, %d only in the copy", c.equal, c.changed, c.created, c.onlyCopy)
}

// held is the revision of the live etcd's mark, and 0 where it holds none of this value.
func (f checkFlags) held(ctx context.Context, live clientv3.KV) (int64, error) {
	var mark *clientv3.GetResponse
	if err := request(ctx, func(ctx context.Context) (err error) {
		mark, err = live.Get(ctx, f.markKey)
		return err
	}); err != nil {
		return 0, fmt.Errorf("the live etcd: %w", err)
	}
	if f.lost(mark) != "" {
		return 0, nil
	}
	return mark.Kvs[0].GetModRevision(), nil
}

// cleanUp runs the restore's cleanup on the copy, as a new ControlPlane does before its first API server starts.
func cleanUp(ctx context.Context, copied *clientv3.Client, mark string) (int, string) {
	var keys, revision int64
	err := request(ctx, func(ctx context.Context) (err error) {
		keys, revision, err = restore.Cleanup(ctx, copied, types.UID(mark), []byte(mark))
		return err
	})
	switch {
	case errors.Is(err, rpctypes.ErrNoSpace):
		return exitNoAnswer, fmt.Sprintf("the copy's etcd refuses the restore's cleanup: %v", err)
	case err != nil:
		return exitNoAnswer, fmt.Sprintf("the restore's cleanup: %v", err)
	case revision == 0:
		return exitFailed, fmt.Sprintf("the restore's cleanup would delete %d keys, and etcd-backup-restore replays a revision as one transaction of at most %d operations", keys, restore.CleanupBound)
	}
	return 0, fmt.Sprintf("the restore's cleanup deletes %d keys", keys)
}

type comparison struct {
	equal, changed, created, onlyCopy, lost int64
	examples                                []string
}

func (c *comparison) lose(key []byte, why string) {
	c.lost++
	if len(c.examples) < examples {
		c.examples = append(c.examples, fmt.Sprintf("%q %s", key, why))
	}
}

// compare holds the live etcd as it is now against the copy, by the mark's revision.
// It pages through the copy, and asks the live etcd for just the range of each page.
func compare(ctx context.Context, copied, live clientv3.KV, revision int64) (comparison, error) {
	var c comparison
	from := "\x00"
	for {
		var page *clientv3.GetResponse
		if err := request(ctx, func(ctx context.Context) (err error) {
			page, err = copied.Get(ctx, from, clientv3.WithFromKey(), clientv3.WithLimit(comparePage))
			return err
		}); err != nil {
			return c, fmt.Errorf("read the copy: %w", err)
		}
		have := make(map[string]*mvccpb.KeyValue, len(page.Kvs))
		for _, kv := range page.Kvs {
			have[string(kv.GetKey())] = kv
		}
		span := []clientv3.OpOption{clientv3.WithFromKey()}
		if page.More {
			span = []clientv3.OpOption{clientv3.WithRange(string(page.Kvs[len(page.Kvs)-1].GetKey()) + "\x00")}
		}
		for start := from; ; {
			var now *clientv3.GetResponse
			if err := request(ctx, func(ctx context.Context) (err error) {
				now, err = live.Get(ctx, start, append(span, clientv3.WithLimit(comparePage))...)
				return err
			}); err != nil {
				return c, fmt.Errorf("read the live etcd: %w", err)
			}
			for _, kv := range now.Kvs {
				was := have[string(kv.GetKey())]
				delete(have, string(kv.GetKey()))
				switch {
				case kv.GetCreateRevision() > revision:
					c.created++
				case was == nil:
					c.lose(kv.GetKey(), "is missing")
				case was.GetCreateRevision() != kv.GetCreateRevision():
					c.lose(kv.GetKey(), fmt.Sprintf("was created at revision %d, in the copy at %d", kv.GetCreateRevision(), was.GetCreateRevision()))
				case kv.GetModRevision() > revision:
					c.changed++
				case was.GetModRevision() != kv.GetModRevision() || was.GetVersion() != kv.GetVersion():
					c.lose(kv.GetKey(), fmt.Sprintf("is at revision %d, in the copy at %d", kv.GetModRevision(), was.GetModRevision()))
				case !bytes.Equal(was.GetValue(), kv.GetValue()):
					c.lose(kv.GetKey(), "holds another value in the copy")
				default:
					c.equal++
				}
			}
			if !now.More {
				break
			}
			start = string(now.Kvs[len(now.Kvs)-1].GetKey()) + "\x00"
		}
		c.onlyCopy += int64(len(have))
		if !page.More {
			return c, nil
		}
		from = string(page.Kvs[len(page.Kvs)-1].GetKey()) + "\x00"
	}
}

func request(ctx context.Context, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return call(ctx)
}

// dial takes an answer of any size. Its Gets are linearizable, which the comparison needs of the live etcd.
func dial(endpoint, cacert, cert, key string) (*clientv3.Client, error) {
	cfg := clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 10 * time.Second, Logger: zap.NewNop()}
	if cert != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("read the client certificate: %w", err)
		}
		pem, err := os.ReadFile(cacert)
		if err != nil {
			return nil, fmt.Errorf("read the CA: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificate in %s", cacert)
		}
		cfg.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: roots, MinVersion: tls.VersionTLS12}
	}
	c, err := clientv3.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", endpoint, err)
	}
	return c, nil
}
