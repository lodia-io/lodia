// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package testetcd starts the etcd that runs in production, and the one of Lodia's own engine, for test files alone.
package testetcd

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/versions"
)

const (
	BinaryEnv       = "LODIA_ETCD_BINARY"
	EngineBinaryEnv = "LODIA_ENGINE_ETCD_BINARY"
)

// readyLine shows that this process holds its client port, which an answer at the port does not
// (https://github.com/etcd-io/etcd/blob/v3.5.27/server/embed/serve.go#L119-L124).
const readyLine = "ready to serve client requests"

const (
	readyWithin  = time.Minute
	stopWithin   = 10 * time.Second
	bindAttempts = 5
	logKept      = 1 << 20
	logShown     = 32 << 10
)

type Config struct {
	QuotaBackendBytes     int64
	SnapshotCount         int
	AdvertiseClientURL    string
	NoStrictReconfigCheck bool
	// The member listens on its socket whatever PeerURL says.
	// That is enough for a member alone, since none dials its own peer URL.
	Name, PeerURL, Token string
	// With TLS the member refuses a client without a certificate of its CA.
	TLS *TLS
	// With GRPCAlone the client port serves no HTTP, which gets another port.
	GRPCAlone bool
}

// TLS names the files of a CA and of one certificate of it, which the member serves with and a client signs in with.
type TLS struct {
	CACert, Cert, Key string
}

type Cluster struct {
	Members []*Member

	t       testing.TB
	all     []*Member
	dir     string
	token   string
	sockets atomic.Int32
	port    func() (string, error)
	env     string
	wanted  string
}

type Member struct {
	Name string
	// ClientURL is picked anew at each start.
	ClientURL string
	PeerURL   string

	listenPeer string
	data       string
	keep       bool
	cluster    *Cluster
	cfg        Config
	attempts   int

	mu       sync.Mutex
	proc     *process
	stopping bool
}

type process struct {
	cmd    *exec.Cmd
	cancel context.CancelFunc
	log    *tail
	done   chan struct{}
	err    error
}

func Start(t testing.TB, cfg Config) *Member {
	t.Helper()
	return StartCluster(t, 1, func(_ int, c *Config) { *c = cfg }).Members[0]
}

// StartEngine starts the etcd of versions.EngineEtcdVersion.
func StartEngine(t testing.TB, cfg Config) *Member {
	t.Helper()
	return StartEngineCluster(t, 1, func(_ int, c *Config) { *c = cfg }).Members[0]
}

func StartEngineCluster(t testing.TB, n int, configure func(i int, cfg *Config)) *Cluster {
	t.Helper()
	c := newCluster(t)
	c.env, c.wanted = EngineBinaryEnv, versions.EngineEtcdVersion
	return c.start(n, configure)
}

// EngineBinary is the path of the etcd of versions.EngineEtcdVersion, for a test that lets lodia-etcd start it.
func EngineBinary(t testing.TB) string {
	t.Helper()
	return binary(t, EngineBinaryEnv, versions.EngineEtcdVersion)
}

func NewTLS(t testing.TB) *TLS {
	t.Helper()
	dir := t.TempDir()
	files := &TLS{CACert: filepath.Join(dir, "ca.crt"), Cert: filepath.Join(dir, "tls.crt"), Key: filepath.Join(dir, "tls.key")}
	if err := files.issue(); err != nil {
		t.Fatal(err)
	}
	return files
}

func (c *TLS) issue() error {
	ca, err := certs.NewCA("etcd-ca", time.Now(), time.Hour)
	if err != nil {
		return err
	}
	leaf, err := ca.Issue(certs.Profile{
		CommonName:  "etcd",
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		Usages:      []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, time.Now(), time.Hour)
	if err != nil {
		return err
	}
	caPEM, caErr := certs.CertPEM(ca.Cert)
	certPEM, certErr := certs.CertPEM(leaf.Cert)
	keyPEM, keyErr := certs.KeyPEM(leaf.Key)
	return errors.Join(caErr, certErr, keyErr,
		os.WriteFile(c.CACert, caPEM, 0o600), os.WriteFile(c.Cert, certPEM, 0o600), os.WriteFile(c.Key, keyPEM, 0o600))
}

// Client is for a client of the member.
func (c *TLS) Client() (*tls.Config, error) {
	pair, err := tls.LoadX509KeyPair(c.Cert, c.Key)
	if err != nil {
		return nil, err
	}
	pem, err := os.ReadFile(c.CACert)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(pem)
	return &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: roots, MinVersion: tls.VersionTLS12}, nil
}

func StartCluster(t testing.TB, n int, configure func(i int, cfg *Config)) *Cluster {
	t.Helper()
	return newCluster(t).start(n, configure)
}

func (c *Cluster) start(n int, configure func(i int, cfg *Config)) *Cluster {
	c.t.Helper()
	for i := range n {
		var cfg Config
		if configure != nil {
			configure(i, &cfg)
		}
		c.Members = append(c.Members, c.Prepare("m"+strconv.Itoa(i), cfg))
	}
	c.boot(c.Members, "new", c.initialCluster(c.Members))
	return c
}

// Prepare gives a member the peer URL that MemberAdd takes. Join starts it.
func (c *Cluster) Prepare(name string, cfg Config) *Member {
	c.t.Helper()
	// This is the name of a file in the members' directory, which no other process can take.
	// An advertised URL has to be host:port, also that of a socket
	// (https://github.com/etcd-io/etcd/blob/v3.5.27/server/embed/config.go#L694-L701).
	socket := "unix://127.0.0.1:" + strconv.Itoa(int(c.sockets.Add(1)))
	m := &Member{
		Name:       cmp.Or(cfg.Name, name),
		PeerURL:    cmp.Or(cfg.PeerURL, socket),
		listenPeer: socket,
		data:       filepath.Join(c.dir, name),
		cluster:    c,
		cfg:        cfg,
	}
	c.all = append(c.all, m)
	return m
}

func (m *Member) Join() {
	c := m.cluster
	c.t.Helper()
	members := append(slices.Clone(c.Members), m)
	c.boot([]*Member{m}, "existing", c.initialCluster(members))
	c.Members = members
}

func (m *Member) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopLocked()
}

// Kill leaves the member no time to save anything.
func (m *Member) Kill() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopping = true
	_ = m.proc.cmd.Process.Kill()
	<-m.proc.done
	m.proc.cancel()
}

// Signal is for SIGSTOP and SIGCONT, and a member that stands still has to go on before the test ends.
func (m *Member) Signal(signal os.Signal) {
	m.cluster.t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.proc.cmd.Process.Signal(signal); err != nil {
		m.cluster.t.Fatal(err)
	}
}

// Restart starts the member on the data that it has, so that a Token in cfg changes nothing.
func (m *Member) Restart(cfg Config) {
	m.cluster.t.Helper()
	m.relaunch(cfg, true)
}

func (m *Member) StartEmpty(cfg Config) {
	m.cluster.t.Helper()
	m.relaunch(cfg, false)
}

// Restore leaves the member stopped, and Restart starts it on the restored data.
func (m *Member) Restore(snapshot string, cfg Config) {
	c := m.cluster
	c.t.Helper()
	m.Stop()
	if err := os.RemoveAll(m.data); err != nil {
		c.t.Fatal(err)
	}
	peer := cmp.Or(cfg.PeerURL, m.listenPeer)
	name := cmp.Or(cfg.Name, m.Name)
	cmd := exec.CommandContext(c.t.Context(), filepath.Join(filepath.Dir(c.binary()), "etcdutl"), "snapshot", "restore", snapshot, //nolint:gosec // G204: etcdutl beside the binary BinaryEnv names
		"--name", name, "--initial-cluster", name+"="+peer, "--initial-cluster-token", cmp.Or(cfg.Token, c.token),
		"--initial-advertise-peer-urls", peer, "--data-dir", m.data)
	if out, err := cmd.CombinedOutput(); err != nil {
		c.t.Fatalf("etcdutl snapshot restore %s: %v\n%s", snapshot, err, out)
	}
}

func (m *Member) relaunch(cfg Config, keep bool) {
	c := m.cluster
	m.Stop()
	m.mu.Lock()
	m.cfg, m.keep = cfg, keep
	m.Name, m.PeerURL = cmp.Or(cfg.Name, m.Name), cmp.Or(cfg.PeerURL, m.listenPeer)
	m.attempts = 0
	m.mu.Unlock()
	c.boot([]*Member{m}, "new", c.initialCluster([]*Member{m}))
}

func newCluster(t testing.TB) *Cluster {
	t.Helper()
	dir, err := os.MkdirTemp("", "etcd-")
	if err != nil {
		t.Fatal(err)
	}
	c := &Cluster{t: t, dir: dir, token: strings.ReplaceAll(t.Name(), "/", "-"), port: freePort, env: BinaryEnv, wanted: versions.EtcdVersion}
	t.Cleanup(func() { c.cleanup() })
	return c
}

func (c *Cluster) cleanup() {
	for _, m := range c.all {
		m.mu.Lock()
		if m.proc != nil && !m.stopping && !c.t.Failed() {
			select {
			case <-m.proc.done:
				if m.proc.err != nil {
					c.t.Errorf("etcd %s died before the test ended: %v", m.Name, m.proc.err)
				}
			default:
			}
		}
		m.stopLocked()
		if c.t.Failed() && m.proc != nil {
			c.t.Logf("etcd %s's log, last %d bytes:\n%s", m.Name, logShown, m.proc.log.last(logShown))
		}
		m.mu.Unlock()
	}
	_ = os.RemoveAll(c.dir)
}

func (c *Cluster) initialCluster(members []*Member) string {
	pairs := make([]string, len(members))
	for i, m := range members {
		pairs[i] = m.Name + "=" + m.PeerURL
	}
	return strings.Join(pairs, ",")
}

func (c *Cluster) binary() string {
	c.t.Helper()
	return binary(c.t, c.env, c.wanted)
}

func binary(t testing.TB, env, version string) string {
	t.Helper()
	binary := os.Getenv(env)
	if binary == "" {
		t.Fatalf("%s is not set: make test fetches etcd %s and sets it, and `export %s=\"$(go run ./test/etcdbinary work/etcd %s)\"` does the same by hand", env, version, env, version)
	}
	return binary
}

func (c *Cluster) boot(members []*Member, state, initial string) {
	c.t.Helper()
	binary := c.binary()
	for _, m := range members {
		m.launch(binary, state, initial)
	}
	pending := slices.Clone(members)
	deadline := time.Now().Add(readyWithin)
	for len(pending) > 0 {
		var waiting []*Member
		for _, m := range pending {
			switch err := m.check(); {
			case err == nil:
			case errors.Is(err, errPortTaken) && m.attempts < bindAttempts:
				m.launch(binary, state, initial)
				waiting = append(waiting, m)
			case errors.Is(err, errNotReady):
				waiting = append(waiting, m)
			default:
				c.t.Fatalf("etcd %s: %v\n%s", m.Name, err, m.logTail())
			}
		}
		pending = waiting
		if len(pending) > 0 {
			if time.Now().After(deadline) {
				c.t.Fatalf("etcd %s was not ready in %s\n%s", pending[0].Name, readyWithin, pending[0].logTail())
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
}

var (
	errNotReady  = errors.New("not ready")
	errPortTaken = errors.New("its client port is taken")
)

func (m *Member) launch(binary, state, initial string) {
	c := m.cluster
	c.t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopLocked()
	m.stopping = false
	m.attempts++
	// A port, since a client runs in another directory than the sockets.
	// Another process can take it before etcd does, and boot then launches again.
	port, err := c.port()
	if err != nil {
		c.t.Fatal(err)
	}
	m.ClientURL = "http://127.0.0.1:" + port
	if m.cfg.TLS != nil {
		m.ClientURL = "https://127.0.0.1:" + port
	}
	if !m.keep {
		if err := os.RemoveAll(m.data); err != nil {
			c.t.Fatal(err)
		}
	}
	advertise := m.ClientURL
	if m.cfg.AdvertiseClientURL != "" {
		advertise = m.cfg.AdvertiseClientURL
	}
	args := []string{
		"--name", m.Name,
		"--data-dir", m.data,
		"--unsafe-no-fsync",
		"--listen-client-urls", m.ClientURL,
		"--advertise-client-urls", advertise,
		"--listen-peer-urls", m.listenPeer,
		"--initial-advertise-peer-urls", m.PeerURL,
		"--initial-cluster", initial,
		"--initial-cluster-state", state,
		"--initial-cluster-token", cmp.Or(m.cfg.Token, c.token),
	}
	if m.cfg.QuotaBackendBytes > 0 {
		args = append(args, "--quota-backend-bytes", strconv.FormatInt(m.cfg.QuotaBackendBytes, 10))
	}
	if m.cfg.SnapshotCount > 0 {
		args = append(args, "--snapshot-count", strconv.Itoa(m.cfg.SnapshotCount))
	}
	if m.cfg.NoStrictReconfigCheck {
		args = append(args, "--strict-reconfig-check=false")
	}
	if m.cfg.GRPCAlone {
		args = append(args, "--listen-client-http-urls", strings.TrimSuffix(m.ClientURL, port)+"0")
	}
	if m.cfg.TLS != nil {
		args = append(args, "--client-cert-auth", "--trusted-ca-file", m.cfg.TLS.CACert, "--cert-file", m.cfg.TLS.Cert, "--key-file", m.cfg.TLS.Key)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, binary, args...) //nolint:gosec // G204: the binary is the one that the cluster's env names
	cmd.Dir = c.dir
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = stopWithin
	endWithTheTestBinary(cmd)
	p := &process{cmd: cmd, cancel: cancel, log: &tail{}, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = p.log, p.log
	if err := cmd.Start(); err != nil {
		cancel()
		c.t.Fatalf("starting %s: %v", binary, err)
	}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	m.proc = p
}

func freePort() (string, error) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer func() { _ = l.Close() }()
	_, port, err := net.SplitHostPort(l.Addr().String())
	return port, err
}

// Port is a free port for an address that a test's etcd keeps over its restarts, and no other test of this machine gets it before this one ends.
// It lies below the ports that the kernel gives to connections: a client that dials while etcd is down could get one of those for its own end
// (https://docs.kernel.org/networking/ip-sysctl.html#ip-variables, `ip_local_port_range`).
func Port(t testing.TB, host string) string {
	t.Helper()
	for range 100 {
		port := strconv.Itoa(10_000 + rand.IntN(20_000))
		// Nothing here speaks UDP, so its socket holds the number against other test binaries and leaves TCP's free for etcd.
		held, err := (&net.ListenConfig{}).ListenPacket(t.Context(), "udp", net.JoinHostPort(host, port))
		if err != nil {
			continue
		}
		t.Cleanup(func() { _ = held.Close() })
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", net.JoinHostPort(host, port))
		if err == nil {
			_ = l.Close()
			return port
		}
	}
	t.Fatal("no port is free")
	return ""
}

func (m *Member) check() error {
	m.mu.Lock()
	p := m.proc
	m.mu.Unlock()
	select {
	case <-p.done:
		if p.log.contains("address already in use") {
			return errPortTaken
		}
		if p.err == nil {
			return errors.New("exited with status 0")
		}
		return fmt.Errorf("exited: %w", p.err)
	default:
	}
	if !p.log.contains(readyLine) {
		return errNotReady
	}
	return m.version()
}

func (m *Member) version() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := clientv3.Config{Endpoints: []string{m.ClientURL}, DialTimeout: 5 * time.Second, Logger: zap.NewNop()}
	if m.cfg.TLS != nil {
		var err error
		if cfg.TLS, err = m.cfg.TLS.Client(); err != nil {
			return err
		}
	}
	c, err := clientv3.New(cfg)
	if err != nil {
		return errNotReady
	}
	defer func() { _ = c.Close() }()
	status, err := c.Status(ctx, m.ClientURL)
	if err != nil {
		return errNotReady
	}
	if want := strings.TrimPrefix(m.cluster.wanted, "v"); status.Version != want {
		return fmt.Errorf("%s is etcd %s, want %s", os.Getenv(m.cluster.env), status.Version, want)
	}
	return nil
}

func (m *Member) logTail() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.proc.log.last(logShown)
}

func (m *Member) stopLocked() {
	p := m.proc
	if p == nil || m.stopping {
		return
	}
	m.stopping = true
	p.cancel()
	<-p.done
}

type tail struct {
	mu  sync.Mutex
	buf []byte
}

func (l *tail) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf = append(l.buf, p...)
	if len(l.buf) > logKept {
		l.buf = bytes.Clone(l.buf[len(l.buf)-logKept/2:])
	}
	return len(p), nil
}

func (l *tail) contains(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return bytes.Contains(l.buf, []byte(s))
}

func (l *tail) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(l.buf)
}

func (l *tail) last(n int) string {
	s := l.String()
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}
