// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
)

const terminationLogEnv = "LODIA_ETCD_TEST_TERMINATION_LOG"

func TestMain(m *testing.M) {
	if path := os.Getenv(terminationLogEnv); path != "" {
		terminationLog = path
		os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

type program struct {
	*exec.Cmd
	termination string
	output      bytes.Buffer
}

func lodiaEtcd(t *testing.T, args ...string) *program {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	p := &program{Cmd: exec.CommandContext(t.Context(), self, args...), termination: filepath.Join(t.TempDir(), "termination-log")}
	p.Env = append(os.Environ(), terminationLogEnv+"="+p.termination)
	p.Stdout, p.Stderr = &p.output, &p.output
	return p
}

func (p *program) ended(t *testing.T) etcdpage.Page {
	t.Helper()
	raw, err := os.ReadFile(p.termination)
	if err != nil {
		t.Fatalf("%v\n%s", err, &p.output)
	}
	var page etcdpage.Page
	if err := json.Unmarshal(raw, &page); err != nil || page.Ended == nil {
		t.Fatalf("the termination message is %q, %v, want the page with the end", raw, err)
	}
	return page
}

type flags struct {
	dir, page, pid string
	own, etcd      []string
}

func flagsFor(t *testing.T, binary string) flags {
	t.Helper()
	dir := t.TempDir()
	f := flags{dir: dir, page: "127.0.0.1:" + testetcd.Port(t, "127.0.0.1"), pid: filepath.Join(dir, "pid")}
	script := filepath.Join(dir, "etcd")
	if err := os.WriteFile(script, fmt.Appendf(nil, "#!/bin/sh\necho $$ > '%s'\nexec '%s' \"$@\"\n", f.pid, binary), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{"claim", "own"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "word"), []byte(`{"id":"a","from":"empty","go":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	client, files := "https://127.0.0.1:"+testetcd.Port(t, "127.0.0.1"), testetcd.NewTLS(t)
	f.own = []string{"start", "--control-plane=uid-1", "--pod=pod-1", "--word=" + filepath.Join(dir, "word"), "--own=" + filepath.Join(dir, "own"), "--page=" + f.page, "--members=" + client}
	f.etcd = []string{
		script, "--name=cp-etcd-0", "--data-dir=" + filepath.Join(dir, "claim", "etcd"), "--unsafe-no-fsync",
		"--listen-client-urls=" + client, "--advertise-client-urls=" + client, "--listen-peer-urls=http://127.0.0.1:0",
		"--initial-advertise-peer-urls=http://127.0.0.1:2380", "--listen-metrics-urls=http://127.0.0.1:" + testetcd.Port(t, "127.0.0.1"),
		"--cert-file=" + files.Cert, "--key-file=" + files.Key, "--trusted-ca-file=" + files.CACert,
	}
	return f
}

func (f flags) line() []string { return slices.Concat(f.own, []string{"--"}, f.etcd) }

func without(flags []string, name string) []string {
	return slices.DeleteFunc(slices.Clone(flags), func(f string) bool { return strings.HasPrefix(f, "--"+name+"=") })
}

func TestACommandLineThatIsNotUnderstoodEndsWith64(t *testing.T) {
	f := flagsFor(t, "/nonexistent/etcd")
	plain := f.line()
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"no flags", []string{"start"}, "--control-plane"},
		{"an unknown flag", slices.Concat(f.own, []string{"--no-such-flag", "--"}, f.etcd), "no-such-flag"},
		{"no ControlPlane", slices.Concat([]string{"start"}, without(f.own[1:], "control-plane"), []string{"--"}, f.etcd), "--control-plane"},
		{"no pod", slices.Concat([]string{"start"}, without(f.own[1:], "pod"), []string{"--"}, f.etcd), "--pod"},
		{"no word", slices.Concat([]string{"start"}, without(f.own[1:], "word"), []string{"--"}, f.etcd), "--word"},
		{"no directory of its own", slices.Concat([]string{"start"}, without(f.own[1:], "own"), []string{"--"}, f.etcd), "--own"},
		{"no page", slices.Concat([]string{"start"}, without(f.own[1:], "page"), []string{"--"}, f.etcd), "--page"},
		{"a page without a port", slices.Concat([]string{"start"}, without(f.own[1:], "page"), []string{"--page=127.0.0.1", "--"}, f.etcd), "--page"},
		{"no members", slices.Concat([]string{"start"}, without(f.own[1:], "members"), []string{"--"}, f.etcd), "--members"},
		{"a member without TLS", slices.Concat([]string{"start"}, without(f.own[1:], "members"), []string{"--members=https://a:2379,http://b:2379", "--"}, f.etcd), "--members"},
		{"a member without a port", slices.Concat([]string{"start"}, without(f.own[1:], "members"), []string{"--members=https://a:2379,https://b", "--"}, f.etcd), "--members"},
		{"no etcd", f.own, "etcd's binary"},
		{"no name", without(plain, "name"), "--name"},
		{"no data directory", without(plain, "data-dir"), "--data-dir"},
		{"no peer address", without(plain, "initial-advertise-peer-urls"), "--initial-advertise-peer-urls"},
		{"no metrics address", without(plain, "listen-metrics-urls"), "--listen-metrics-urls"},
		{"no client address", without(plain, "advertise-client-urls"), "--advertise-client-urls"},
		{"no certificate", without(plain, "cert-file"), "--cert-file"},
		{"no key", without(plain, "key-file"), "--key-file"},
		{"no CA", without(plain, "trusted-ca-file"), "--trusted-ca-file"},
		{"a name twice", append(slices.Clone(plain), "--name", "other"), "--name"},
		{"two peer addresses", append(without(plain, "initial-advertise-peer-urls"), "--initial-advertise-peer-urls=http://a:2380,http://b:2380"), "--initial-advertise-peer-urls"},
		{"a metrics address with TLS", append(without(plain, "listen-metrics-urls"), "--listen-metrics-urls=https://127.0.0.1:2386"), "--listen-metrics-urls"},
		{"the members", append(slices.Clone(plain), "--initial-cluster=a=http://a:2380"), "--initial-cluster "},
		{"the members' state", append(slices.Clone(plain), "--initial-cluster-state", "new"), "--initial-cluster-state"},
		{"the token", append(slices.Clone(plain), "-initial-cluster-token=x"), "--initial-cluster-token"},
		{"a directory of its own for the log", append(slices.Clone(plain), "--wal-dir", f.dir), "--wal-dir"},
		{"a file of flags", append(slices.Clone(plain), "--config-file="+f.dir), "--config-file"},
		{"a new cluster of the old data", append(slices.Clone(plain), "--force-new-cluster"), "--force-new-cluster"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := lodiaEtcd(t, c.args...)
			_ = p.Run()
			if code := p.ProcessState.ExitCode(); code != 64 {
				t.Fatalf("it ended with %d, want 64\n%s", code, &p.output)
			}
			if page := p.ended(t); page.Ended.Who != etcdpage.EndedHelper || !strings.Contains(page.Ended.Reason+" ", c.want) {
				t.Errorf("the termination message says %+v, want %q", page.Ended, c.want)
			}
		})
	}
	for _, args := range [][]string{nil, {"stop"}, {"install"}, {"install", "a", "b"}, {"revision"}, {"revision", "a", "b"}} {
		p := lodiaEtcd(t, args...)
		_ = p.Run()
		if code := p.ProcessState.ExitCode(); code != 64 || !strings.Contains(p.output.String(), "usage:") {
			t.Errorf("%q ended with %d and %q, want 64 and the usage", args, code, &p.output)
		}
	}
}

func TestAFaultOfItsOwnEndsWith70(t *testing.T) {
	taken, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = taken.Close() }()
	for _, c := range []struct {
		name string
		args func(flags) []string
		want string
	}{
		{"no etcd is there", func(f flags) []string {
			f.etcd[0] += "-missing"
			return f.line()
		}, "etcd-missing"},
		{"its address is another's", func(f flags) []string {
			f.own[5] = "--page=" + taken.Addr().String()
			return f.line()
		}, "address already in use"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := lodiaEtcd(t, c.args(flagsFor(t, "/nonexistent/etcd"))...)
			_ = p.Run()
			if code := p.ProcessState.ExitCode(); code != 70 {
				t.Fatalf("it ended with %d, want 70\n%s", code, &p.output)
			}
			if page := p.ended(t); page.Ended.Who != etcdpage.EndedHelper || !strings.Contains(page.Ended.Reason, c.want) {
				t.Errorf("the termination message says %+v, want %q", page.Ended, c.want)
			}
		})
	}
}

func TestTheHelperEndsAsItsEtcdDid(t *testing.T) {
	binary := testetcd.EngineBinary(t)
	for _, c := range []struct {
		name string
		etcd []string
		to   func(p *program, etcd int)
		code int
		want etcdpage.Ended
	}{
		{"etcd refuses its flags", []string{"--no-such-flag"}, nil, 2, etcdpage.Ended{Who: etcdpage.EndedEtcd, Code: new(2)}},
		{"a signal ends etcd", nil, func(_ *program, etcd int) { _ = syscall.Kill(etcd, syscall.SIGKILL) }, 137, etcdpage.Ended{Who: etcdpage.EndedEtcd, Signal: 9}},
		{"the helper is told to end", nil, func(p *program, _ int) { _ = p.Process.Signal(syscall.SIGTERM) }, 143, etcdpage.Ended{Who: etcdpage.EndedHelper}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := flagsFor(t, binary)
			p := lodiaEtcd(t, append(f.line(), c.etcd...)...)
			p.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := p.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = syscall.Kill(-p.Process.Pid, syscall.SIGKILL) })
			if c.to != nil {
				if !runs(t, f.page) {
					_ = syscall.Kill(-p.Process.Pid, syscall.SIGKILL)
					_ = p.Wait()
					t.Fatalf("etcd does not run\n%s", &p.output)
				}
				c.to(p, pidIn(t, f.pid))
			}
			_ = p.Wait()
			page := p.ended(t)
			if code := p.ProcessState.ExitCode(); code != c.code {
				t.Errorf("it ended with %d, want %d\n%s", code, c.code, &p.output)
			}
			if code := page.Ended.Code; page.Pod != "pod-1" || page.State != etcdpage.StateRuns || page.Ended.Who != c.want.Who || page.Ended.Signal != c.want.Signal ||
				(code == nil) != (c.want.Code == nil) || code != nil && *code != *c.want.Code || (page.Ended.Who == etcdpage.EndedHelper) != (page.Ended.Reason != "") {
				t.Errorf("the termination message says %+v, want the state and %+v", page, c.want)
			}
		})
	}
}

func TestRevisionPrintsOneObjectOrEndsWithOneLine(t *testing.T) {
	t.Parallel()
	f := flagsFor(t, testetcd.EngineBinary(t))
	p := lodiaEtcd(t, f.line()...)
	p.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-p.Process.Pid, syscall.SIGKILL) })
	if !runs(t, f.page) {
		_ = syscall.Kill(-p.Process.Pid, syscall.SIGKILL)
		_ = p.Wait()
		t.Fatalf("etcd does not run\n%s", &p.output)
	}
	tls, err := (&testetcd.TLS{CACert: f.file("trusted-ca-file"), Cert: f.file("cert-file"), Key: f.file("key-file")}).Client()
	if err != nil {
		t.Fatal(err)
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{f.file("advertise-client-urls")}, TLS: tls, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	put, err := client.Put(t.Context(), "/held", "1")
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Process.Signal(syscall.SIGTERM)
	_ = p.Wait()

	p = lodiaEtcd(t, "revision", filepath.Join(f.file("data-dir"), "member", "snap", "db"))
	err = p.Run()
	if want := fmt.Sprintf("{\"revision\":%d}\n", put.Header.GetRevision()); err != nil || p.output.String() != want {
		t.Errorf("it printed %q and ended with %v, want %q", &p.output, err, want)
	}
	p = lodiaEtcd(t, "revision", f.own[3][len("--word="):])
	_ = p.Run()
	if code := p.ProcessState.ExitCode(); code != 70 || !strings.HasPrefix(p.output.String(), "Error: ") || strings.Count(p.output.String(), "\n") != 1 {
		t.Errorf("for a text it printed %q and ended with %d, want one line and 70", &p.output, code)
	}
}

func (f flags) file(name string) string {
	for _, flag := range f.etcd {
		if value, is := strings.CutPrefix(flag, "--"+name+"="); is {
			return value
		}
	}
	return ""
}

func pidIn(t *testing.T, file string) int {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		raw, _ := os.ReadFile(file)
		if line, whole := strings.CutSuffix(string(raw), "\n"); whole {
			pid, err := strconv.Atoi(line)
			if err != nil {
				t.Fatal(err)
			}
			return pid
		}
	}
	t.Fatalf("%s has no process", file)
	return 0
}

func runs(t *testing.T, page string) bool {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+page+etcdpage.StartPath, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(request)
		if err != nil {
			continue
		}
		var says etcdpage.Page
		err = json.NewDecoder(res.Body).Decode(&says)
		_ = res.Body.Close()
		if err == nil && says.State == etcdpage.StateRuns {
			return true
		}
	}
	return false
}

func TestInstallCopiesTheProgramOverWhatItFinds(t *testing.T) {
	dir := t.TempDir()
	to := filepath.Join(dir, "lodia-etcd")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.Stat(self)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, bytes.Repeat([]byte("x"), int(want.Size())+1), 0o755); err != nil {
		t.Fatal(err)
	}
	p := lodiaEtcd(t, "install", dir)
	if err := p.Run(); err != nil {
		t.Fatalf("%v\n%s", err, &p.output)
	}
	got, err := os.Stat(to)
	if err != nil {
		t.Fatal(err)
	}
	if got.Size() != want.Size() || got.Mode().Perm()&0o111 != 0o111 {
		t.Errorf("the copy has %d bytes and the mode %v, want the %d of the program, executable", got.Size(), got.Mode(), want.Size())
	}
	p = lodiaEtcd(t, "install", filepath.Join(dir, "missing"))
	_ = p.Run()
	if code := p.ProcessState.ExitCode(); code != 70 {
		t.Errorf("without the directory it ended with %d, want 70\n%s", code, &p.output)
	}
}
