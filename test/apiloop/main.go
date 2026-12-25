// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command apiloop sends requests to an API server at a fixed rate, on new connections and on reused ones.
// The e2e suite reads its log (test/e2e/loops.go).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	slicePath = "/apis/discovery.k8s.io/v1/namespaces/default/endpointslices/kubernetes"
	// test/e2e creates the ConfigMap with this data, so that no patch changes it.
	// kube-apiserver calls the webhooks for such a patch all the same
	// (https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/registry/generic/registry/store.go#L837-L843),
	// and writes nothing to etcd
	// (https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/storage/etcd3/store.go#L562-L575).
	writePatch    = `{"data":{"apiloop":"unchanged"}}`
	maxFailedBody = 4096
)

type tally struct {
	Sent    int64 `json:"sent"`
	OK      int64 `json:"ok"`
	Failed  int64 `json:"failed"`
	Empty   int64 `json:"empty"`
	Retried int64 `json:"retried"`
}

type summary struct {
	Since  time.Time `json:"since"`
	Time   time.Time `json:"time"`
	Fresh  tally     `json:"fresh"`
	Reused tally     `json:"reused"`
}

type counter struct {
	sent, ok, failed, empty, retried atomic.Int64
}

func (c *counter) tally() tally {
	return tally{Sent: c.sent.Load(), OK: c.ok.Load(), Failed: c.failed.Load(), Empty: c.empty.Load(), Retried: c.retried.Load()}
}

func main() {
	kubeconfig := flag.String("kubeconfig", "", "a kubeconfig whose user and certificate authority the requests use")
	server := flag.String("server", "", "the API server's URL, in place of the kubeconfig's")
	rate := flag.Int("rate", 10, "requests per second on each kind of connection")
	timeout := flag.Duration("timeout", 5*time.Second, "how long one request may take")
	write := flag.String("write", "", "a ConfigMap, as namespace/name, to patch instead of reading the kubernetes EndpointSlice")
	change := flag.Bool("change", false, "give the ConfigMap of --write another value with each patch, so that etcd has to store it")
	flag.Parse()
	if err := run(*kubeconfig, *server, *write, *change, *rate, *timeout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type request struct {
	url    string
	patch  []byte
	change bool
}

func run(kubeconfig, server, write string, change bool, rate int, timeout time.Duration) error {
	cfg, err := clientcmd.BuildConfigFromFlags(server, kubeconfig)
	if err != nil {
		return err
	}
	target := request{url: cfg.Host + slicePath}
	if write != "" {
		namespace, name, ok := strings.Cut(write, "/")
		if !ok {
			return fmt.Errorf("--write=%s is not namespace/name", write)
		}
		target = request{url: cfg.Host + "/api/v1/namespaces/" + namespace + "/configmaps/" + name, patch: []byte(writePatch), change: change}
	}
	fresh, reused, err := clients(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	counts := summary{Since: time.Now()}
	var f, r counter
	go send(ctx, fresh, target, "fresh", rate, timeout, &f)
	go send(ctx, reused, target, "reused", rate, timeout, &r)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-tick.C:
			counts.Time, counts.Fresh, counts.Reused = now, f.tally(), r.tally()
			line, err := json.Marshal(counts)
			if err != nil {
				return err
			}
			fmt.Printf("counts %s\n", line)
		}
	}
}

func clients(cfg *rest.Config) (*http.Client, *http.Client, error) {
	tlsConfig, err := rest.TLSConfigFor(cfg)
	if err != nil {
		return nil, nil, err
	}
	var made []*http.Client
	// Each has a TLS configuration of its own, since an HTTP/2 transport adds its protocol to the one that it is given.
	for _, transport := range []*http.Transport{
		{TLSClientConfig: tlsConfig.Clone(), DisableKeepAlives: true},
		{TLSClientConfig: tlsConfig.Clone(), ForceAttemptHTTP2: true},
	} {
		authenticated, err := rest.HTTPWrappersForConfig(cfg, transport)
		if err != nil {
			return nil, nil, err
		}
		// Not client-go's client: that repeats a GET whose connection broke, which would hide a lost request
		// (https://github.com/kubernetes/client-go/blob/v0.37.1/rest/request.go#L1066-L1078).
		made = append(made, &http.Client{Transport: authenticated})
	}
	return made[0], made[1], nil
}

func send(ctx context.Context, c *http.Client, r request, name string, rate int, timeout time.Duration, n *counter) {
	tick := time.NewTicker(time.Second / time.Duration(rate))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case start := <-tick.C:
			sent, next := n.sent.Add(1), r
			if r.change {
				next.patch = fmt.Appendf(nil, `{"data":{"apiloop":"%s %d"}}`, name, sent)
			}
			go func() {
				empty, followed, err := call(ctx, c, next, timeout)
				switch {
				case ctx.Err() != nil:
					return
				case err != nil:
					fmt.Printf("failed %s %s %d: %v\n", start.UTC().Format(time.RFC3339Nano), name, n.failed.Add(1), err)
				case empty:
					n.empty.Add(1)
					fmt.Printf("empty %s %s\n", start.UTC().Format(time.RFC3339Nano), name)
				default:
					n.ok.Add(1)
				}
				if followed != "" {
					n.retried.Add(1)
					fmt.Printf("retried %s %s: %s\n", start.UTC().Format(time.RFC3339Nano), name, followed)
				}
			}()
		}
	}
}

// call follows a Retry-After on a 429 or a 5xx, as client-go does
// (https://github.com/kubernetes/client-go/blob/v0.37.1/rest/with_retry.go#L308-L318),
// but only once.
// It also returns the answer that asked for it.
func call(ctx context.Context, c *http.Client, r request, timeout time.Duration) (bool, string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	empty, wait, err := callOnce(ctx, c, r)
	if wait < 0 {
		return empty, "", err
	}
	followed := err.Error()
	select {
	case <-ctx.Done():
		return false, followed, ctx.Err()
	case <-time.After(wait):
	}
	empty, _, err = callOnce(ctx, c, r)
	return empty, followed, err
}

// callOnce says whether a read found the slice empty, and how long a Retry-After asks to wait, or -1.
func callOnce(ctx context.Context, c *http.Client, r request) (bool, time.Duration, error) {
	method, body := http.MethodGet, io.Reader(nil)
	if r.patch != nil {
		method, body = http.MethodPatch, bytes.NewReader(r.patch)
	}
	req, err := http.NewRequestWithContext(ctx, method, r.url, body)
	if err != nil {
		return false, -1, err
	}
	if r.patch != nil {
		req.Header.Set("Content-Type", string(types.MergePatchType))
	}
	resp, err := c.Do(req)
	if err != nil {
		return false, -1, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		wait := time.Duration(-1)
		retryAfter := resp.Header.Get("Retry-After")
		if seconds, err := strconv.Atoi(retryAfter); err == nil && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError) {
			wait = time.Duration(seconds) * time.Second
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxFailedBody))
		if err != nil {
			body = fmt.Appendf(body, " (reading the body: %v)", err)
		}
		return false, wait, fmt.Errorf("status %s, Retry-After %q, body %q", resp.Status, retryAfter, body)
	}
	if r.patch != nil {
		_, err := io.Copy(io.Discard, resp.Body)
		return false, -1, err
	}
	var slice discoveryv1.EndpointSlice
	if err := json.NewDecoder(resp.Body).Decode(&slice); err != nil {
		return false, -1, err
	}
	return len(slice.Endpoints) == 0, -1, nil
}
