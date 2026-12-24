// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package restore_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	page           = 1000
	within         = 30 * time.Second
	minions        = "/registry/minions/"
	authentication = "/registry/configmaps/kube-system/extension-apiserver-authentication"
)

func etcdOf(t *testing.T, cfg testetcd.Config) *clientv3.Client {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{testetcd.Start(t, cfg).ClientURL}, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func put(t *testing.T, c *clientv3.Client, keys ...string) int64 {
	t.Helper()
	var revision int64
	for batch := range slices.Chunk(keys, 100) {
		var ops []clientv3.Op
		for _, key := range batch {
			ops = append(ops, clientv3.OpPut(key, "of the source"))
		}
		response, err := c.Txn(t.Context()).Then(ops...).Commit()
		if err != nil {
			t.Fatal(err)
		}
		revision = response.Header.GetRevision()
	}
	return revision
}

func named(prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%snode-%05d", prefix, i)
	}
	return keys
}

func count(t *testing.T, c *clientv3.Client, prefix string) int64 {
	t.Helper()
	response, err := c.Get(t.Context(), prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	return response.Count
}

func markerOf(t *testing.T, c *clientv3.Client) (string, int64) {
	t.Helper()
	response, err := c.Get(t.Context(), restore.MarkerKey(restoredUID))
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Kvs) == 0 {
		return "", 0
	}
	return string(response.Kvs[0].GetValue()), response.Kvs[0].GetModRevision()
}

func deletesSince(t *testing.T, c *clientv3.Client, revision int64, want int) map[int64]int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), within)
	defer cancel()
	seen, each := 0, map[int64]int{}
	for response := range c.Watch(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithRev(revision+1), clientv3.WithFilterPut()) {
		if err := response.Err(); err != nil {
			t.Fatal(err)
		}
		for _, event := range response.Events {
			each[event.GetKv().GetModRevision()]++
			seen++
		}
		if seen >= want {
			break
		}
	}
	if seen != want {
		t.Errorf("the etcd deleted %d keys, want %d", seen, want)
	}
	return each
}

type watchedKV struct {
	clientv3.KV
	asks    func(ctx context.Context)
	commits func() error
}

func (kv watchedKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if kv.asks != nil {
		kv.asks(ctx)
	}
	return kv.KV.Get(ctx, key, opts...)
}

func (kv watchedKV) Txn(ctx context.Context) clientv3.Txn {
	if kv.asks != nil {
		kv.asks(ctx)
	}
	return watchedTxn{Txn: kv.KV.Txn(ctx), commits: kv.commits}
}

type watchedTxn struct {
	clientv3.Txn
	commits func() error
}

func (t watchedTxn) If(cs ...clientv3.Cmp) clientv3.Txn {
	return watchedTxn{Txn: t.Txn.If(cs...), commits: t.commits}
}

func (t watchedTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	return watchedTxn{Txn: t.Txn.Then(ops...), commits: t.commits}
}

func (t watchedTxn) Else(ops ...clientv3.Op) clientv3.Txn {
	return watchedTxn{Txn: t.Txn.Else(ops...), commits: t.commits}
}

func (t watchedTxn) Commit() (*clientv3.TxnResponse, error) {
	if t.commits != nil {
		if err := t.commits(); err != nil {
			return nil, err
		}
	}
	return t.Txn.Commit()
}

func second(do func() error) func() error {
	n := 0
	return func() error {
		if n++; n == 2 {
			return do()
		}
		return nil
	}
}

func TestTheCleanupDeletesItsKeysAndNothingBeside(t *testing.T) {
	c := etcdOf(t, testetcd.Config{})
	put(t, c,
		"/registry/minions/n",
		"/registry/leases/kube-system/kube-controller-manager",
		"/registry/leases/kube-node-lease/n",
		"/registry/certificatesigningrequests/c",
		"/registry/podcertificaterequests/default/p",
		"/registry/secrets/kube-system/bootstrap-token-abcdef",
		authentication,
	)
	beside := []string{
		"/registry/certificatesigningrequestsx/c",
		authentication + "-x",
		"/registry/leases/kube-node-lease-x/l",
		"/registry/leases/kube-system-x/l",
		"/registry/minionsx/n",
		"/registry/podcertificaterequestsx/p",
		"/registry/secrets/kube-system/bootstrap-tokenx",
		"/registry/secrets/kube-system/other",
		"/registry/volumeattachments/v",
	}
	put(t, c, beside...)

	deleted, _, err := restore.Cleanup(t.Context(), c, within, restoredUID, []byte("cleaned up"))
	if err != nil || deleted != 7 {
		t.Fatalf("the cleanup deleted %d keys, %v; want 7", deleted, err)
	}
	response, err := c.Get(t.Context(), "/registry/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, kv := range response.Kvs {
		left = append(left, string(kv.GetKey()))
	}
	if !slices.Equal(left, beside) {
		t.Errorf("the cleanup left\n%v\nwant\n%v", left, beside)
	}
}

func TestTheCleanupOfALargeClusterDeletesAtMostAPageInOneRevision(t *testing.T) {
	const nodes, deletes = 5200, 2*5200 + 1
	c := etcdOf(t, testetcd.Config{})
	source := put(t, c, slices.Concat(
		named(minions, nodes), named("/registry/leases/kube-node-lease/", nodes), []string{authentication}, named("/registry/minionsx/", nodes))...)

	deleted, revision, err := restore.Cleanup(t.Context(), c, within, restoredUID, []byte("cleaned up"))
	if err != nil || deleted != deletes {
		t.Fatalf("the cleanup deleted %d keys, %v; want %d", deleted, err, deletes)
	}
	if value, at := markerOf(t, c); value != "cleaned up" || at != revision {
		t.Errorf("the marker holds %q at revision %d, want the value at %d, which the cleanup returned", value, at, revision)
	}
	if left, beside := count(t, c, "/registry/"), count(t, c, "/registry/minionsx/"); left != nodes || beside != nodes {
		t.Errorf("the cleanup left %d keys, %d of them those beside its ranges, want these %d alone", left, beside, nodes)
	}
	for at, n := range deletesSince(t, c, source, deletes) {
		if n > page || at > revision {
			t.Errorf("revision %d deleted %d keys, want at most %d, and none past the marker's revision %d", at, n, page, revision)
		}
	}
}

func TestACleanupThatFailsMidwayIsFinishedByTheNext(t *testing.T) {
	c := etcdOf(t, testetcd.Config{})
	put(t, c, named(minions, 2*page+1)...)
	unanswered := errors.New("injected: the etcd did not answer")

	deleted, revision, err := restore.Cleanup(t.Context(), watchedKV{KV: c, commits: second(func() error { return unanswered })}, within, restoredUID, []byte("first"))
	if !errors.Is(err, unanswered) || deleted != page || revision != 0 {
		t.Errorf("a cleanup whose second page fails returned %d keys at revision %d, %v; want %d, none and the page's error", deleted, revision, err, page)
	}
	if value, at := markerOf(t, c); at != 0 {
		t.Errorf("a cleanup that failed left the marker %q", value)
	}

	deleted, revision, err = restore.Cleanup(t.Context(), c, within, restoredUID, []byte("second"))
	if err != nil || deleted != page+1 {
		t.Errorf("the next cleanup deleted %d keys, %v; want the %d that the first left", deleted, err, page+1)
	}
	if value, at := markerOf(t, c); value != "second" || at != revision || count(t, c, minions) != 0 {
		t.Errorf("the marker holds %q at revision %d beside %d Nodes, want the next cleanup's at %d and none", value, at, count(t, c, minions), revision)
	}
}

func TestACleanupStopsAtAMarkerThatAppearsBetweenTwoPages(t *testing.T) {
	c := etcdOf(t, testetcd.Config{})
	put(t, c, named(minions, 2*page+1)...)
	var marked int64
	late := watchedKV{KV: c, commits: second(func() error {
		marked = put(t, c, restore.MarkerKey(restoredUID))
		return nil
	})}

	deleted, revision, err := restore.Cleanup(t.Context(), late, within, restoredUID, []byte("late"))
	if err != nil || deleted != page || revision != marked {
		t.Errorf("the cleanup returned %d keys at revision %d, %v; want %d at the marker's %d", deleted, revision, err, page, marked)
	}
	if value, at := markerOf(t, c); value == "late" || at != marked || count(t, c, minions) != page+1 {
		t.Errorf("a late cleanup left %d Nodes and the marker %q at revision %d, want %d and the marker as it was at %d", count(t, c, minions), value, at, page+1, marked)
	}
}

func TestOnceTheMarkerExistsACleanupDeletesNothing(t *testing.T) {
	c := etcdOf(t, testetcd.Config{QuotaBackendBytes: 1 << 20})
	put(t, c, minions+"source")
	_, marked, err := restore.Cleanup(t.Context(), c, within, restoredUID, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	again := func(when string) {
		t.Helper()
		deleted, revision, err := restore.Cleanup(t.Context(), c, within, restoredUID, []byte("again"))
		if err != nil || deleted != 0 || revision != marked {
			t.Errorf("a cleanup %s returned %d keys at revision %d, %v; want none at the marker's %d", when, deleted, revision, err, marked)
		}
		if value, at := markerOf(t, c); value != "first" || at != marked {
			t.Errorf("a cleanup %s left the marker %q at revision %d, want the first's at %d", when, value, at, marked)
		}
	}

	put(t, c, minions+"joined-since")
	again("beside a Node that joined since")
	if count(t, c, minions) != 1 {
		t.Error("the Node that joined since is gone")
	}

	if _, err := c.Delete(t.Context(), minions+"joined-since"); err != nil {
		t.Fatal(err)
	}
	for i := 0; err == nil; i++ {
		_, err = c.Put(t.Context(), fmt.Sprintf("/filler/%d", i), strings.Repeat("x", 256<<10))
	}
	if !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("the etcd does not come to its quota: %v", err)
	}
	again("in an etcd at its quota")
}

func TestEachRequestOfTheCleanupHasADeadlineOfItsOwn(t *testing.T) {
	c := etcdOf(t, testetcd.Config{})
	put(t, c, minions+"source")
	var last time.Time
	requests := 0
	kv := watchedKV{KV: c, asks: func(ctx context.Context) {
		requests++
		until, bounded := ctx.Deadline()
		if !bounded || !until.After(last) || time.Until(until) > within {
			t.Errorf("request %d has until %s, bounded %t, want a deadline within %s and past the last one's, %s", requests, until, bounded, within, last)
		}
		last = until
	}}

	if _, _, err := restore.Cleanup(t.Context(), kv, within, restoredUID, []byte("cleaned up")); err != nil || requests == 0 {
		t.Fatalf("the cleanup sent %d requests, %v", requests, err)
	}
}
