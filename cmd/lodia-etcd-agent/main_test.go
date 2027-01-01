// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	asProgram    = "LODIA_ETCD_AGENT_TEST_PROGRAM"
	namespace    = "0191a1b2-c3d4-7000-8000-000000000001"
	controlPlane = "0191a1b2-c3d4-7000-8000-000000000002"
	own          = namespace + "/controlplanes/" + controlPlane + "/"
)

func TestMain(m *testing.M) {
	if os.Getenv(asProgram) != "" {
		os.Exit(run(os.Args[1:], os.Stderr))
	}
	os.Exit(storetest.Run(m))
}

func storeFlagsOf(t *testing.T, endpoint string) []string {
	t.Helper()
	volume := t.TempDir()
	if err := os.Mkdir(filepath.Join(volume, "..one"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"accessKeyID": "a", "secretAccessKey": "s", "region": "us-east-1", "s3ForcePathStyle": "true"} {
		if err := os.WriteFile(filepath.Join(volume, "..one", name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("..one", filepath.Join(volume, "..data")); err != nil {
		t.Fatal(err)
	}
	return []string{"--store-provider=S3", "--store-endpoint=" + endpoint, "--store-bucket=saves", "--store-prefix=", "--namespace=" + namespace, "--control-plane=" + controlPlane, "--credentials=" + volume}
}

func without(flags []string, name string) []string {
	return slices.DeleteFunc(slices.Clone(flags), func(f string) bool { return strings.HasPrefix(f, "--"+name+"=") })
}

func TestACommandLineThatIsNotUnderstoodEndsWith64(t *testing.T) {
	store := storeFlagsOf(t, "")
	runs := slices.Concat([]string{"run", "--member=https://127.0.0.1:2379", "--trusted-ca-file=ca", "--cert-file=cert", "--key-file=key", "--page=127.0.0.1:0", "--pod=pod-1", "--schedule=0 0 * * *", "--keep=7"}, store)
	fetches := slices.Concat([]string{"fetch", "--directory=" + t.TempDir()}, store)
	byName, ofCluster := append(slices.Clone(fetches), "--object=o"), append(slices.Clone(fetches), "--cluster=00000000000000c1", "--least-revision=0")
	type row struct {
		args []string
		says string
	}
	rows := []row{
		{nil, "usage"},
		{[]string{"--help"}, "usage"},
		{[]string{"save"}, "usage"},
		{append(slices.Clone(runs), "--hold=1m"), "hold"},
		{append(slices.Clone(runs), "more"), "more"},
		{append(slices.Clone(runs), "--period=0"), "--period"},
		{append(slices.Clone(runs), "--period=5m"), "period"},
		{append(without(runs, "keep"), "--keep=-1"), "--keep"},
		{append(without(runs, "schedule"), "--schedule=daily"), "--schedule"},
		{append(without(runs, "member"), "--member=http://127.0.0.1:2379"), "--member"},
		{fetches, "--object"},
		{append(slices.Clone(byName), "--cluster=00000000000000c1"), "--cluster"},
		{append(slices.Clone(byName), "--least-revision=1"), "--least-revision"},
		{append(slices.Clone(byName), "--sha256="), "--sha256"},
		{append(slices.Clone(byName), "--sha256=ABC"), "--sha256"},
		{append(slices.Clone(fetches), "--object="), "--object"},
		{append(slices.Clone(ofCluster), "--sha256="+strings.Repeat("0", 64)), "--sha256"},
		{without(ofCluster, "least-revision"), "--least-revision"},
		{append(slices.Clone(ofCluster), "--least-revision=-1"), "--least-revision"},
		{append(without(ofCluster, "cluster"), "--cluster=c1"), "--cluster"},
		{append(slices.Clone(byName), "more"), "more"},
	}
	for _, flag := range []string{"member", "trusted-ca-file", "cert-file", "key-file", "page", "pod", "schedule", "keep", "store-provider", "store-bucket", "namespace", "control-plane", "credentials"} {
		rows = append(rows, row{without(runs, flag), "--" + flag})
	}
	for _, flag := range []string{"directory", "store-provider", "store-bucket", "namespace", "control-plane", "credentials"} {
		rows = append(rows, row{without(byName, flag), "--" + flag})
	}
	for _, c := range rows {
		var said bytes.Buffer
		if code := run(c.args, &said); code != 64 || !strings.Contains(said.String(), c.says) {
			t.Errorf("%q ends with %d and %q, want 64 and a word of %s", c.args, code, said.String(), c.says)
		}
	}
}

type program struct {
	*exec.Cmd
	said bytes.Buffer
}

func start(t *testing.T, args ...string) *program {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	p := &program{Cmd: exec.CommandContext(t.Context(), self, args...)}
	p.Env = append(os.Environ(), asProgram+"=yes")
	p.Stdout, p.Stderr = &p.said, &p.said
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if p.ProcessState == nil {
			_ = p.Process.Kill()
			_ = p.Wait()
		}
		if t.Failed() {
			t.Logf("the program says:\n%s", &p.said)
		}
	})
	return p
}

func (p *program) ends(t *testing.T, signal os.Signal) int {
	t.Helper()
	if signal != nil {
		if err := p.Process.Signal(signal); err != nil {
			t.Fatal(err)
		}
	}
	_ = p.Wait()
	return p.ProcessState.ExitCode()
}

func (p *program) lastLine() string {
	lines := strings.Split(strings.TrimSpace(p.said.String()), "\n")
	return lines[len(lines)-1]
}

func fill(t *testing.T, endpoint string, conf *tls.Config, data int) {
	t.Helper()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, TLS: conf, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	source := rand.NewChaCha8([32]byte{1})
	value := make([]byte, 256<<10)
	for i := range data / len(value) {
		_, _ = source.Read(value)
		if _, err := client.Put(t.Context(), fmt.Sprint("/", i), string(value)); err != nil {
			t.Fatal(err)
		}
	}
}

type pod struct {
	store  *storetest.S3
	flags  []string
	page   string
	client *http.Client
}

func podOf(t *testing.T, data int) *pod {
	t.Helper()
	files := testetcd.NewTLS(t)
	member := testetcd.StartEngine(t, testetcd.Config{TLS: files})
	conf, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	fill(t, member.ClientURL, conf, data)
	return podBeside(t, member.ClientURL, files)
}

func podBeside(t *testing.T, member string, files *testetcd.TLS) *pod {
	t.Helper()
	conf, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	store := storetest.New(t, "saves")
	return &pod{
		store: store,
		flags: slices.Concat([]string{
			"run", "--member=" + member, "--trusted-ca-file=" + files.CACert, "--cert-file=" + files.Cert, "--key-file=" + files.Key,
			"--page=" + address, "--pod=pod-1", "--schedule=0 0 30 2 *", "--keep=1",
		}, storeFlagsOf(t, store.URL)),
		page:   "https://" + address + etcdpage.SavesPath,
		client: &http.Client{Transport: &http.Transport{TLSClientConfig: conf, DisableKeepAlives: true}, Timeout: 5 * time.Second},
	}
}

func (p *pod) await(t *testing.T, what string, holds func(etcdpage.Saves) bool) etcdpage.Saves {
	t.Helper()
	var raw []byte
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		response, err := p.client.Get(p.page)
		if err != nil {
			continue
		}
		raw, err = io.ReadAll(response.Body)
		_ = response.Body.Close()
		var page etcdpage.Saves
		if err == nil && json.Unmarshal(raw, &page) == nil && holds(page) {
			return page
		}
	}
	t.Fatalf("no page in 20 s says that %s; the last:\n%s", what, raw)
	return etcdpage.Saves{}
}

func (p *pod) left() (objects, uploads int) {
	entries, begun := p.store.Under(own)
	return len(entries), len(begun)
}

func TestTheMemberIsAskedWithoutTheProxyOfTheEnvironment(t *testing.T) {
	asked := make(chan string, 100)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked <- r.Method + " " + r.Host
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(proxy.Close)
	t.Setenv("HTTPS_PROXY", proxy.URL)
	p := podBeside(t, "https://member.invalid:2379", testetcd.NewTLS(t))
	start(t, p.flags...)
	p.await(t, "the member was asked in vain", func(page etcdpage.Saves) bool { return !page.Silent.IsZero() })
	select {
	case said := <-asked:
		t.Errorf("the proxy of the environment was asked %q", said)
	default:
	}
}

func TestATermInTheMiddleOfASaveEndsTheAgentWith0AndLeavesNothing(t *testing.T) {
	t.Parallel()
	p := podOf(t, 40<<20)
	p.store.Next("UploadPart", storetest.Fault{Rate: 1 << 20})
	agent := start(t, p.flags...)
	p.store.Await(t, "UploadPart", 1)
	begun := time.Now()
	if code := agent.ends(t, syscall.SIGTERM); code != 0 {
		t.Errorf("the agent ends with %d, want 0", code)
	}
	if took := time.Since(begun); took > 5*time.Second {
		t.Errorf("the agent took %s to end", took)
	}
	if objects, uploads := p.left(); objects+uploads > 0 {
		t.Errorf("%d objects and %d uploads are left", objects, uploads)
	}
	if last := agent.lastLine(); !strings.Contains(last, `"uploadsLeft":0`) {
		t.Errorf("the last line is %s", last)
	}
}

func TestATermBesideAStoreThatHangsEndsTheAgentWithin15Seconds(t *testing.T) {
	t.Parallel()
	p := podOf(t, 40<<20)
	hold := make(chan struct{})
	defer close(hold)
	for _, operation := range []string{"UploadPart", "AbortMultipartUpload", "ListMultipartUploads"} {
		p.store.Next(operation, storetest.Fault{Hold: hold}, storetest.Fault{Hold: hold})
	}
	agent := start(t, p.flags...)
	p.store.Await(t, "UploadPart", 1)
	begun := time.Now()
	if code := agent.ends(t, syscall.SIGTERM); code != 0 {
		t.Errorf("the agent ends with %d, want 0", code)
	}
	if took := time.Since(begun); took > 15*time.Second {
		t.Errorf("the agent took %s to end", took)
	}
	if last := agent.lastLine(); !strings.Contains(last, `"uploadsLeft":1`) {
		t.Errorf("the last line is %s, want the upload that nobody could end", last)
	}
}

func TestTheNextAgentGoesOnFromWhatAKilledOneLeft(t *testing.T) {
	t.Parallel()
	p := podOf(t, 1<<20)
	kill := func(operation string, calls int) {
		t.Helper()
		agent := start(t, p.flags...)
		p.store.Await(t, operation, calls)
		agent.ends(t, syscall.SIGKILL)
	}
	hold := make(chan struct{})
	defer close(hold)

	p.store.Now = func() time.Time { return time.Now().Add(-3 * time.Hour) }
	p.store.Next("UploadPart", storetest.Fault{Hold: hold})
	kill("UploadPart", 1)
	if objects, uploads := p.left(); objects != 0 || uploads != 1 {
		t.Fatalf("an agent killed within its upload left %d objects and %d uploads, want none and 1", objects, uploads)
	}

	p.store.Next("CompleteMultipartUpload", storetest.Fault{Answer: true, Hold: hold})
	kill("CompleteMultipartUpload", 1)
	if objects, _ := p.left(); objects != 1 {
		t.Fatalf("an agent killed after its upload was complete left %d objects, want 1", objects)
	}

	next := start(t, p.flags...)
	page := p.await(t, "the save counts", func(p etcdpage.Saves) bool { return p.Newest != nil })
	p.await(t, "the upload is ended", func(etcdpage.Saves) bool { _, uploads := p.left(); return uploads == 0 })
	if page.Newest.Cause != "first" || page.Newest.SHA256 != "" {
		t.Errorf("the newest save is %+v, want the one that the store lists", page.Newest)
	}
	if code := next.ends(t, syscall.SIGTERM); code != 0 {
		t.Errorf("the next agent ends with %d", code)
	}
	if objects, _ := p.left(); objects != 1 {
		t.Errorf("%d saves are there, want 1", objects)
	}

	newest, err := objectstore.ParseSave(page.Newest.Object)
	if err != nil {
		t.Fatal(err)
	}
	for revision := range newest.Revision {
		p.store.Put(own + objectstore.Save{Cluster: newest.Cluster, Revision: revision, Time: time.Now(), Member: newest.Member, Cause: objectstore.CausePeriod}.Key())
	}
	before, _ := p.left()
	p.store.Next("DeleteObjects", storetest.Fault{}, storetest.Fault{Hold: hold})
	kill("DeleteObjects", 2)
	if objects, _ := p.left(); objects != before-1 {
		t.Fatalf("an agent killed within its retention left %d saves of %d, want one less", objects, before)
	}
	start(t, p.flags...)
	p.await(t, "the three newest are left", func(etcdpage.Saves) bool { objects, _ := p.left(); return objects == 3 })
}

func TestFetchEndsWithItsWordsInTheLastLine(t *testing.T) {
	store := storetest.New(t, "saves")
	store.Put(own + "broken")
	directory := t.TempDir()
	for _, c := range []struct {
		object string
		code   int
		words  string
	}{{"broken", 3, "broken: the object is not a whole save: "}, {"none", 1, "get none: NoSuchKey: "}} {
		p := start(t, slices.Concat([]string{"fetch", "--directory=" + directory, "--object=" + c.object}, storeFlagsOf(t, store.URL))...)
		if code := p.ends(t, nil); code != c.code || !strings.HasPrefix(p.lastLine(), c.words) {
			t.Errorf("the download of %s ends with %d and %q, want %d and %q", c.object, code, p.lastLine(), c.code, c.words)
		}
	}
	if entries, err := os.ReadDir(directory); err != nil || len(entries) > 0 {
		t.Errorf("the directory has %v, %v, want nothing", entries, err)
	}
}
