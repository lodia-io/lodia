// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package tenantclient has every client of a tenant's API server (docs/decisions/one-client-for-a-tenant.md).
// The tenant's administrator is untrusted, and can put a server of their own in the place of a built-in API group
// (docs/decisions/who-is-trusted.md).
package tenantclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

type Options struct {
	// Connections caps the connections of a client, so it has to be as many as the requests that the controller sends one tenant at once.
	Connections int
	// Timeout bounds a dial and a TLS handshake, which net/http runs on a context detached from the request's.
	Timeout time.Duration
	// Dial takes the place of the default dialer.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
}

type Client struct {
	api *rest.RESTClient
}

var errUnbounded = errors.New("tenantclient bounds the transport of a client only when it is an *http.Transport")

// errUnusable stands for every error of clientcmd's.
// Where a name stands twice it quotes the whole list, tokens and keys included
// (https://github.com/kubernetes/client-go/blob/v0.37.4/tools/clientcmd/api/v1/conversion.go#L77).
var errUnusable = errors.New("client-go cannot use the kubeconfig, and its reason may quote a token or a key")

// Config refuses a kubeconfig that names a file or a program before client-go opens anything.
// Whoever may write the Secret could else have the operator send its own ServiceAccount token to a server of their choice
// (https://github.com/kubernetes/client-go/blob/v0.37.4/tools/clientcmd/client_config.go#L278-L286).
func Config(kubeconfig []byte) (*rest.Config, error) {
	parsed, err := clientcmd.Load(kubeconfig)
	if err != nil {
		return nil, errUnusable
	}
	if fields := outside(parsed); len(fields) > 0 {
		return nil, fmt.Errorf("the kubeconfig has %s, and Lodia opens no file and runs no program that a kubeconfig names", strings.Join(fields, ", "))
	}
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*parsed, "", &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	if err != nil {
		return nil, errUnusable
	}
	return cfg, nil
}

func outside(kubeconfig *clientcmdapi.Config) []string {
	var fields []string
	note := func(set bool, field string) {
		if set {
			fields = append(fields, field)
		}
	}
	for _, user := range kubeconfig.AuthInfos {
		if user == nil {
			continue
		}
		note(user.TokenFile != "", "tokenFile")
		note(user.Exec != nil, "exec")
		note(user.AuthProvider != nil, "auth-provider")
		note(user.ClientCertificate != "", "client-certificate")
		note(user.ClientKey != "", "client-key")
	}
	for _, cluster := range kubeconfig.Clusters {
		note(cluster != nil && cluster.CertificateAuthority != "", "certificate-authority")
	}
	// A map gives its entries in a random order, and the error is to be the same at each try.
	slices.Sort(fields)
	return slices.Compact(fields)
}

func New(cfg *rest.Config, opts Options) (*Client, error) {
	cfg = rest.CopyConfig(cfg)
	// Read once, here: client-go wraps the transport of a CA or a client pair that it reads from files, and capResponses bounds only a bare one
	// (https://github.com/kubernetes/client-go/blob/v0.37.3/transport/transport.go#L216-L229, https://github.com/kubernetes/client-go/blob/v0.37.3/transport/cache.go#L128-L172).
	if err := rest.LoadTLSFiles(cfg); err != nil {
		return nil, err
	}
	// The Service in the namespace is never behind a proxy from the environment.
	// This also has client-go build a transport for this client alone, as capResponses needs it.
	cfg.Proxy = http.ProxyURL(nil)
	cfg.UserAgent = rest.DefaultKubernetesUserAgent()
	// Below zero client-go has no limiter.
	// Its default, 5 requests a second with a burst of 10, stops a list of the Nodes at about 34 pages inside Timeout.
	// A pass sends a bounded number of requests, and the tenant's API server limits what it serves
	// (https://kubernetes.io/docs/concepts/cluster-administration/flow-control/).
	cfg.QPS = -1
	var below http.RoundTripper
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper {
		below = next
		return capResponses(next, opts.Connections, opts.Timeout)
	})
	// Without h2 here client-go configures no HTTP/2
	// (https://github.com/kubernetes/apimachinery/blob/v0.37.1/pkg/util/net/http.go#L196-L208),
	// whose pool does not cap its connections
	// (docs/decisions/tenant-clients-speak-http1.md).
	cfg.NextProtos = []string{"http/1.1"}
	// net/http then asks for no gzip and decodes none
	// (https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3021-L3038):
	// its pool would keep a gzip reader past the read.
	cfg.DisableCompression = true
	cfg.Dial = opts.dialContext
	cfg.AcceptContentTypes, cfg.ContentType = "application/json", "application/json"
	// client-go writes each warning into the log by default.
	// It is the tenant's text, any answer may carry any number, and one may repeat the Secret or the token that Lodia sent.
	cfg.WarningHandlerWithContext = rest.NoWarnings{}
	// client-go asks for one, and DoRaw never uses it.
	cfg.NegotiatedSerializer = serializer.NewCodecFactory(runtime.NewScheme()).WithoutConversion()
	transport, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	if _, ok := below.(*http.Transport); !ok {
		return nil, fmt.Errorf("%w; client-go built a %T", errUnbounded, below)
	}
	transport.CheckRedirect = noRedirects
	api, err := rest.UnversionedRESTClientForConfigAndClient(cfg, transport)
	if err != nil {
		return nil, err
	}
	return &Client{api: api}, nil
}

func noRedirects(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func (o Options) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	dial := o.Dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	return dial(ctx, network, address)
}

func (c *Client) Close() {
	utilnet.CloseIdleConnectionsFor(c.api.Client.Transport)
}

func (c *Client) HTTP() *http.Client { return c.api.Client }

func (c *Client) Get() *rest.Request { return c.api.Get() }

func (c *Client) Post() *rest.Request { return c.api.Post() }

func (c *Client) Patch(patch types.PatchType) *rest.Request { return c.api.Patch(patch) }

func (c *Client) Delete() *rest.Request { return c.api.Delete() }

// Clients keep a client for each control plane.
// Each controller has Clients of its own, so that a tenant that hangs in one holds no connection that another waits for.
type Clients struct {
	opts Options
	mu   sync.Mutex
	kept map[types.NamespacedName]*kept
}

type kept struct {
	kubeconfig []byte
	client     *Client
}

func NewClients(opts Options) *Clients {
	return &Clients{opts: opts, kept: map[types.NamespacedName]*kept{}}
}

func (c *Clients) Of(key types.NamespacedName, kubeconfig []byte) (*Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.kept[key]
	if previous != nil && bytes.Equal(previous.kubeconfig, kubeconfig) {
		return previous.client, nil
	}
	cfg, err := Config(kubeconfig)
	if err != nil {
		return nil, err
	}
	client, err := New(cfg, c.opts)
	if err != nil {
		return nil, err
	}
	if previous != nil {
		previous.client.Close()
	}
	c.kept[key] = &kept{kubeconfig: kubeconfig, client: client}
	return client, nil
}

func (c *Clients) Forget(key types.NamespacedName) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if previous := c.kept[key]; previous != nil {
		previous.client.Close()
	}
	delete(c.kept, key)
}
