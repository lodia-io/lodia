// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command lodia-exec is several programs in one image.
// The modes serve, addr, proxy and probe are the way of a tenant's pods to their API (docs/decisions/apiserver-proxy.md).
// The gate waits for konnectivity's agents
// (docs/decisions/konnectivity.md),
// audit copies the audit log
// (docs/decisions/audit.md),
// and discovery serves the public discovery
// (docs/decisions/public-discovery.md).
// Through install and wait-etcd each start of kube-apiserver waits for its etcd
// (docs/decisions/an-api-server-waits-for-etcd.md),
// and through install and wait each start of kube-scheduler for its API server
// (docs/decisions/component-per-deployment.md).
// In wait-secrets kube-controller-manager awaits its bundle
// (docs/decisions/the-cluster-ca-waits-for-no-node.md).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"go.lodia.io/lodia/internal/auditcopy"
	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/discoveryserver"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/konnectivitygate"
	"go.lodia.io/lodia/internal/selfcopy"
	"go.lodia.io/lodia/internal/tenantclient"
	"go.lodia.io/lodia/internal/tunnel"
	"go.lodia.io/lodia/internal/volumewatch"
)

const usage = "usage: lodia-exec serve|addr|proxy|probe|gate|install|wait|wait-etcd|wait-secrets|audit|discovery [flags]"

const (
	exitFailed = 1
	exitUsage  = 2
)

const waitEvery = 500 * time.Millisecond

// waitTimeout is kube-apiserver's own for a connection to its etcd
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L67-L70):
// a shorter one could hold back for ever a component that would start.
const waitTimeout = 20 * time.Second

// waitDialer bounds a dial with its name lookup, which takes a second beside each dead nameserver, and a pod has three at most
// (https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/#pod-dns-config).
// One that hangs on a packet lost while the node's rules are written starts over sooner.
var waitDialer = &net.Dialer{Timeout: 4 * time.Second}

var dialEtcd = waitDialer.DialContext

// terminationLog is the kubelet's default terminationMessagePath.
var terminationLog = "/dev/termination-log"

var execute = syscall.Exec

func main() {
	// First of all, since even a panic goes to stderr, which the container runtime logs among the events on stdout.
	// Without the file audit copies all the same: a copier that never starts keeps its API server's replica unready.
	if len(os.Args) > 1 && os.Args[1] == "audit" {
		_ = redirectStderr(terminationLog)
	}
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	log := slog.New(slog.NewJSONHandler(stderr, nil))
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, usage)
		return exitUsage
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:], stderr, log)
	case "addr":
		return addr(ctx, args[1:], stderr, log)
	case "proxy":
		return proxy(ctx, args[1:], stderr, log)
	case "probe":
		return probe(ctx, args[1:], stderr, log)
	case "gate":
		return gate(ctx, args[1:], stderr, log)
	case "install":
		return install(args[1:], stderr, log)
	case "wait":
		return wait(ctx, args[1:], stderr, log)
	case "wait-etcd":
		return waitEtcd(ctx, args[1:], log)
	case "wait-secrets":
		return waitSecrets(ctx, args[1:], log)
	case "audit":
		return audit(ctx, args[1:], stderr, log)
	case "discovery":
		return serveDiscovery(ctx, args[1:], stderr, log)
	default:
		_, _ = fmt.Fprintln(stderr, usage)
		return exitUsage
	}
}

func serve(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	flags := newFlags("serve", stderr)
	listen := flags.String("listen", "", "Address the outer TLS sessions arrive on. Required.")
	hostname := flags.String("hostname", "", "The tunnel's host; any other server name is refused. Required.")
	certDir := flags.String("cert-dir", "", "Directory of the mounted serving pair: tls.crt and tls.key. Required.")
	upstream := flags.String("upstream", "", "Address of the API server each session is spliced to. Required.")
	healthAddr := flags.String("health-probe-bind-address", "", "Address of /healthz, which answers while the accept loop runs. Required.")
	if code, done := parse(flags, args); done {
		return code
	}
	if *listen == "" || *hostname == "" || *certDir == "" || *upstream == "" || *healthAddr == "" {
		log.ErrorContext(ctx, "--listen, --hostname, --cert-dir, --upstream and --health-probe-bind-address are required")
		return exitUsage
	}
	server := tunnel.NewServer(*listen, *hostname, *certDir, *upstream, *healthAddr, log)
	server.LimitHeap()
	return finish(log, server.Run(ctx))
}

func addr(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	flags := newFlags("addr", stderr)
	address := flags.String("address", "", "The IP address to hold on lo. Required.")
	check := flags.Bool("check", false, "Exit 0 if the address is on lo, and do nothing else.")
	if code, done := parse(flags, args); done {
		return code
	}
	ip, err := netip.ParseAddr(*address)
	if err != nil {
		log.ErrorContext(ctx, "--address must be an IP address", "error", err)
		return exitUsage
	}
	a := tunnel.NewAddress(ip, tunnel.NewKernel(), log)
	if *check {
		return finish(log, a.Check())
	}
	return finish(log, a.Run(ctx))
}

func proxy(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	flags := newFlags("proxy", stderr)
	listen := flags.String("listen", "", "The advertise address and port pods connect to. Required.")
	upstream := flags.String("upstream", "", "The host:port each connection is spliced to: the tunnel's with --tunnel, else the API server's. Required.")
	outer := flags.Bool("tunnel", false, "Open the tunnel's outer TLS session to the upstream; without it the proxy splices as it is.")
	ca := flags.String("ca", "", "Directory of the mounted CA of the cluster: ca.crt, which verifies the API server behind the readiness check and, with --tunnel, the tunnel's server. Required.")
	socket := flags.String("socket", "", "Path of the Unix socket probe asks. Required.")
	if code, done := parse(flags, args); done {
		return code
	}
	if *listen == "" || *upstream == "" || *ca == "" || *socket == "" {
		log.ErrorContext(ctx, "--listen, --upstream, --ca and --socket are required")
		return exitUsage
	}
	p, err := tunnel.NewProxy(*listen, *upstream, *outer, *ca, *socket, log)
	if err != nil {
		log.ErrorContext(ctx, "--upstream must be host:port", "error", err)
		return exitUsage
	}
	return finish(log, p.Run(ctx))
}

func probe(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	flags := newFlags("probe", stderr)
	socket := flags.String("socket", "", "Path of the Unix socket proxy answers on. Required.")
	ready := flags.Bool("ready", false, "Ask whether proxy completes a TLS handshake with the API server through its upstream, rather than whether it runs; the cause of a no goes to the output.")
	if code, done := parse(flags, args); done {
		return code
	}
	if *socket == "" {
		log.ErrorContext(ctx, "--socket is required")
		return exitUsage
	}
	ask := tunnel.Live
	if *ready {
		ask = tunnel.Ready
	}
	if err := ask(ctx, *socket); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return exitFailed
	}
	return 0
}

// gate exits 0 on every path: one that fails keeps kube-apiserver from starting.
func gate(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	flags := newFlags("gate", stderr)
	kubeconfig := flags.String("kubeconfig", "", "konnectivity-server's kubeconfig, which names its certificate files relative to itself; the agents are read through it. Required.")
	metrics := flags.String("metrics", "", "The URL of konnectivity-server's admin metrics. Required.")
	if code, done := parse(flags, args); done {
		if code != 0 {
			log.ErrorContext(ctx, "the flags do not parse; the gate holds nothing")
		}
		return 0
	}
	if *kubeconfig == "" {
		log.ErrorContext(ctx, "--kubeconfig is required; the gate holds nothing")
		return 0
	}
	if *metrics == "" {
		log.ErrorContext(ctx, "--metrics is required; the gate holds nothing")
		return 0
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		log.ErrorContext(ctx, "the kubeconfig does not load; the gate holds nothing", "error", err)
		return 0
	}
	tenant, err := tenantclient.New(cfg, konnectivitygate.TenantOptions())
	if err != nil {
		log.ErrorContext(ctx, "no client of the API server's Service; the gate holds nothing", "error", err)
		return 0
	}
	defer tenant.Close()
	(&konnectivitygate.Gate{Metrics: *metrics, HTTP: &http.Client{}, Tenant: tenant, Log: log}).Run(ctx)
	return 0
}

func wait(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	var command []string
	if i := slices.Index(args, "--"); i >= 0 {
		args, command = args[:i], args[i+1:]
	}
	flags := newFlags("wait", stderr)
	kubeconfig := flags.String("kubeconfig", "", "The kubeconfig of the component that waits, which names its certificate files relative to itself. Required.")
	if code, done := parse(flags, args); done {
		return code
	}
	switch {
	case *kubeconfig == "":
		log.ErrorContext(ctx, "--kubeconfig is required")
		return exitUsage
	case len(command) == 0:
		log.ErrorContext(ctx, "a command after -- is required")
		return exitUsage
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		return finish(log, err)
	}
	return becomeWhenReady(ctx, command, "kube-apiserver", log, func(ctx context.Context) error {
		err := ask(ctx, cfg)
		// Any status is an answer: the API server's Service leads to no replica that is still starting.
		if answered := apierrors.APIStatus(nil); errors.As(err, &answered) {
			return nil
		}
		return err
	})
}

func waitEtcd(ctx context.Context, command []string, log *slog.Logger) int {
	flags := flagsOf(command)
	if flags["etcd-servers"] == "" {
		log.ErrorContext(ctx, "a command with --etcd-servers is required")
		return exitUsage
	}
	var asks []func(context.Context) error
	for server := range strings.SplitSeq(flags["etcd-servers"], ",") {
		asks = append(asks, func(ctx context.Context) error {
			if err := brought(flags); err != nil {
				return err
			}
			return askEtcd(ctx, flags, server)
		})
	}
	return becomeWhenReady(ctx, command, "etcd", log, asks...)
}

// askEtcd asks what kube-apiserver's own check of its etcd asks: a read through the quorum, which a full etcd answers, too.
// With Lodia's flags its client is kube-apiserver's but for the one address, the dial and its bounds, the one attempt, and the keepalive, which would first ping after the try
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L258-L351).
func askEtcd(ctx context.Context, flags map[string]string, server string) error {
	credentials, err := transport.TLSInfo{
		TrustedCAFile: flags["etcd-cafile"], CertFile: flags["etcd-certfile"], KeyFile: flags["etcd-keyfile"],
	}.ClientConfig()
	if err != nil {
		return err
	}
	var connected peer.Peer
	etcd, err := clientv3.New(clientv3.Config{
		Endpoints:       []string{server},
		TLS:             credentials,
		Logger:          zap.NewNop(),
		MaxUnaryRetries: 1,
		DialOptions: []grpc.DialOption{
			// With it gRPC ignores the environment's proxy, and no Service of the namespace is behind one
			// (https://github.com/grpc/grpc-go/blob/v1.86.0/resolver_wrapper.go#L84-L93).
			grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
				return dialEtcd(ctx, "tcp", address)
			}),
			// gRPC's own bound is as long as the try's, and where it ends a connection first, the cause reads as a failed handshake
			// (https://github.com/grpc/grpc-go/blob/v1.86.0/clientconn.go#L1366-L1381).
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.DefaultConfig, MinConnectTimeout: 2 * waitTimeout}),
			grpc.WithChainUnaryInterceptor(once(&connected)),
		},
	})
	if err != nil {
		return err
	}
	defer func() { _ = etcd.Close() }()
	_, err = etcd.Get(ctx, "/registry/health")
	cause := status.Convert(err).Message()
	// etcd may end the read first, by the same deadline, and then gRPC's code alone names it
	// (https://github.com/grpc/grpc-go/blob/v1.86.0/internal/transport/http2_client.go#L1326-L1332).
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		cause = "timed out"
	}
	switch {
	case err == nil:
		return nil
	case connected.Addr != nil:
		return fmt.Errorf("read through the quorum of %s: %s", server, cause)
	case ctx.Err() != nil:
		// A dial would have ended sooner (waitDialer), and etcd takes connections before it is in a quorum and can answer
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/embed/serve.go#L133-L137).
		return fmt.Errorf("%s accepts the connection and does not answer, as an etcd does until it has a quorum", server)
	}
	return fmt.Errorf("connect to %s: %s", server, cause)
}

// once notes a connection, and has the call fail as soon as the address takes none.
// Else the client waits, and dials again after ever longer pauses, while await comes again in half a second
// (https://github.com/etcd-io/etcd/blob/v3.7.5/client/v3/options.go#L24-L46).
func once(connected *peer.Peer) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoke(ctx, method, req, reply, conn, append(opts, grpc.WaitForReady(false), grpc.Peer(connected))...)
	}
}

func waitSecrets(ctx context.Context, args []string, log *slog.Logger) int {
	flags := flagsOf(args)
	if !await(ctx, "the kubelet", log, func(context.Context) error { return brought(flags) }) {
		return exitFailed
	}
	return 0
}

func flagsOf(args []string) map[string]string {
	flags := map[string]string{}
	for _, arg := range args {
		name, value, _ := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		flags[name] = value
	}
	return flags
}

func brought(flags map[string]string) error {
	for _, flag := range slices.Sorted(maps.Keys(flags)) {
		if err := volumewatch.Brought(flag, filepath.Dir(flags[flag])); err != nil {
			return err
		}
	}
	return nil
}

func becomeWhenReady(ctx context.Context, command []string, awaited string, log *slog.Logger, asks ...func(context.Context) error) int {
	path, err := exec.LookPath(command[0])
	if err != nil {
		return finish(log, err)
	}
	if !await(ctx, awaited, log, asks...) {
		return 0
	}
	return finish(log, execute(path, command, os.Environ()))
}

// await tries each of asks by itself until one of them has an answer, and is false where the wait was told to end.
func await(ctx context.Context, awaited string, log *slog.Logger, asks ...func(context.Context) error) bool {
	waiting, end := context.WithCancel(logr.NewContext(ctx, logr.FromSlogHandler(log.Handler())))
	defer end()
	var waits sync.WaitGroup
	for _, ask := range asks {
		waits.Go(func() {
			defer end()
			tryUntilAnswered(waiting, awaited, ask)
		})
	}
	waits.Wait()
	if ctx.Err() != nil {
		return false
	}
	log.InfoContext(ctx, "the wait is over", "for", awaited)
	return true
}

func tryUntilAnswered(ctx context.Context, awaited string, ask func(context.Context) error) {
	var causes faillog.Log
	for {
		try, cancel := context.WithTimeout(ctx, waitTimeout)
		err := ask(try)
		cancel()
		if err == nil || ctx.Err() != nil {
			return
		}
		causes.Info(ctx, time.Now(), "waiting", err, "for", awaited)
		select {
		case <-ctx.Done():
			return
		case <-time.After(waitEvery):
		}
	}
}

// ask has a client of its own, since a client reads its files once and Lodia may replace them between two tries.
func ask(ctx context.Context, cfg *rest.Config) error {
	client, err := tenantclient.New(cfg, tenantclient.Options{Connections: 1, Timeout: waitTimeout, Dial: waitDialer.DialContext})
	if err != nil {
		return err
	}
	defer client.Close()
	_, err = client.Do(ctx, client.Get().AbsPath("/readyz"))
	return err
}

func install(args []string, stderr io.Writer, log *slog.Logger) int {
	if len(args) != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: lodia-exec install <path>")
		return exitUsage
	}
	return finish(log, selfcopy.To(args[0]))
}

func audit(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	flags := newFlags("audit", stderr)
	file := flags.String("file", "", "kube-apiserver's audit log file, whose backups it reads from the same directory. Required.")
	position := flags.String("position", "", "The file it saves its position in, whose name is no backup's. Required.")
	if code, done := parse(flags, args); done {
		return code
	}
	if *file == "" || *position == "" {
		log.ErrorContext(ctx, "--file and --position are required")
		return exitUsage
	}
	return finish(log, auditcopy.New(*file, *position, os.Stdout).Run(ctx))
}

func serveDiscovery(ctx context.Context, args []string, stderr io.Writer, log *slog.Logger) int {
	flags := newFlags("discovery", stderr)
	baseURL := flags.String("url", "", "The base URL of every published tenant's issuer, <url>/<ControlPlane UID>: https, a lowercase DNS host, no port. Required.")
	namespace := flags.String("namespace", "", "The namespace of the documents' ConfigMaps. Required.")
	listen := flags.String("listen", "", "Address the documents are served on. Required.")
	probeListen := flags.String("probe-listen", "", "Address of /healthz and /readyz. Required.")
	if code, done := parse(flags, args); done {
		return code
	}
	if *baseURL == "" || *namespace == "" || *listen == "" || *probeListen == "" {
		log.ErrorContext(ctx, "--url, --namespace, --listen and --probe-listen are required")
		return exitUsage
	}
	// A bad value then stalls the rollout, and the old replicas serve on.
	if err := discovery.ValidateURL(*baseURL); err != nil {
		log.ErrorContext(ctx, "--url is no base URL of the public discovery", "error", err)
		return exitUsage
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return finish(log, err)
	}
	server, err := discoveryserver.New(cfg, discoveryserver.Options{URL: *baseURL, Namespace: *namespace, ShutdownDelay: 15 * time.Second, Log: log})
	if err != nil {
		return finish(log, err)
	}
	public, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *listen)
	if err != nil {
		return finish(log, err)
	}
	probes, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *probeListen)
	if err != nil {
		_ = public.Close()
		return finish(log, err)
	}
	return finish(log, server.Serve(ctx, public, probes))
}

func newFlags(mode string, stderr io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(mode, flag.ContinueOnError)
	flags.SetOutput(stderr)
	return flags
}

func parse(flags *flag.FlagSet, args []string) (code int, done bool) {
	switch err := flags.Parse(args); {
	case errors.Is(err, flag.ErrHelp):
		return 0, true
	case err != nil:
		return exitUsage, true
	case flags.NArg() > 0:
		_, _ = fmt.Fprintf(flags.Output(), "unexpected argument %q\n", flags.Arg(0))
		return exitUsage, true
	}
	return 0, false
}

func finish(log *slog.Logger, err error) int {
	if err != nil {
		log.Error("stopped", "error", err)
		return exitFailed
	}
	return 0
}
