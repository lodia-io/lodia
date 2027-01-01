// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage_test

import (
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
)

func TestAWordsClusterHasTheIDThatEtcdGivesIt(t *testing.T) {
	for _, peer := range []string{"https://cp-etcd-0.cp-etcd.tenants.svc:2380", "http://[2001:db8::1]:2380"} {
		for _, id := range []string{wordID, "a", "0"} {
			t.Run(peer+" "+id, func(t *testing.T) {
				t.Parallel()
				word := etcdpage.Word{ID: id, From: etcdpage.FromEmpty}
				const controlPlane = "5b0a7c1e-6a56-4c0e-9d0f-2f1f6ad0a7f4"
				member := testetcd.StartEngine(t, testetcd.Config{PeerURL: peer, Token: word.Token(controlPlane)})
				client, err := clientv3.New(clientv3.Config{Endpoints: []string{member.ClientURL}, Logger: zap.NewNop()})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = client.Close() }()
				status, err := client.Status(t.Context(), member.ClientURL)
				if err != nil {
					t.Fatal(err)
				}
				if got, want := word.Cluster(controlPlane, peer), etcdpage.ID(status.Header.GetClusterId()); got != want {
					t.Errorf("the word's cluster is reckoned as %s, and etcd says %s", got, want)
				}
			})
		}
	}
}

func TestAWordThatIsRefusedStillHasItsID(t *testing.T) {
	for _, c := range []struct{ name, raw, want string }{
		{"an unknown field behind it", `{"id":"a-1","from":"empty","new":{"x":1}}`, "a-1"},
		{"an unknown field before it", `{"new":{"x":1},"from":"empty","id":"a-1"}`, "a-1"},
		{"a field of another type before it", `{"go":"yes","id":"a-1"}`, "a-1"},
		{"an id that is none", `{"id":"A 1","from":"empty"}`, ""},
		{"no JSON", `a-1`, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := etcdpage.WordID([]byte(c.raw)); got != c.want {
				t.Errorf("the id is read as %q, want %q", got, c.want)
			}
		})
	}
}
