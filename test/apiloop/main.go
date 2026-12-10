// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command apiloop reads the kubernetes EndpointSlice from an API server at a
// fixed rate on new connections and at the same rate on reused ones, or, with
// --write, sends a merge patch of one ConfigMap instead, with the data the e2e
// suite creates it with, so that no request changes it. It follows an
// answer's Retry-After once, as client-go does, and retries nothing else. It
// prints each request that fails, with its number among its connection kind's
// failures and the failed answer's Retry-After and body, each that finds the
// slice empty or follows a Retry-After, and every second the counts so far,
// after "counts ", as JSON; the e2e suite reads them from its log. Given
// neither --kubeconfig nor --server, it calls the API server of the cluster
// its pod runs in with its ServiceAccount's token, as client-go's in-cluster
// configuration does.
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
	// writePatch is the write mode's merge patch, the data test/e2e creates
	// the ConfigMap with.
	writePatch = `{"data":{"apiloop":"unchanged"}}`
	// maxFailedBody bounds a failed answer's body in the pod's log.
	maxFailedBody = 4096
)

// tally counts a loop's requests: sent, answered with the slice, failed,
// answered with an empty slice, and, of all of them, those that followed a
// Retry-After.
type tally struct {
	Sent    int64 `json:"sent"`
	OK      int64 `json:"ok"`
	Failed  int64 `json:"failed"`
	Empty   int64 `json:"empty"`
	Retried int64 `json:"retried"`
}

// summary is what the program prints every second.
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
	flag.Parse()
	if err := run(*kubeconfig, *server, *write, *rate, *timeout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// request is what each request of a loop sends: a GET of the slice, or a
// merge patch of the ConfigMap at url.
type request struct {
	url   string
	patch []byte
}

func run(kubeconfig, server, write string, rate int, timeout time.Duration) error {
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
		target = request{url: cfg.Host + "/api/v1/namespaces/" + namespace + "/configmaps/" + name, patch: []byte(writePatch)}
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

// clients are the HTTP clients of the loop on new connections and of the one
// on reused ones, each sending cfg's token, which re-reads a token file as
// client-go does. Each transport gets a TLS configuration of its own, since an
// HTTP/2 transport adds its protocol to the one it is given.
func clients(cfg *rest.Config) (*http.Client, *http.Client, error) {
	tlsConfig, err := rest.TLSConfigFor(cfg)
	if err != nil {
		return nil, nil, err
	}
	var made []*http.Client
	for _, transport := range []*http.Transport{
		{TLSClientConfig: tlsConfig.Clone(), DisableKeepAlives: true},
		{TLSClientConfig: tlsConfig.Clone(), ForceAttemptHTTP2: true},
	} {
		authenticated, err := rest.HTTPWrappersForConfig(cfg, transport)
		if err != nil {
			return nil, nil, err
		}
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
			n.sent.Add(1)
			go func() {
				empty, followed, err := call(ctx, c, r, timeout)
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

// call follows a Retry-After on a 429 or a 5xx once, as client-go does
// (https://github.com/kubernetes/client-go/blob/v0.37.1/rest/with_retry.go#L308-L318),
// and returns the answer that asked for it.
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

// callOnce returns whether a read found the slice empty, never a write, and
// the wait an answer's Retry-After asks for, or -1.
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
