// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/url"
	"slices"
	"strings"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	"go.lodia.io/lodia/internal/etcdpage"
)

// patience is how many looks in a row pass without an answer before that counts as none although a port accepts.
const patience = 3

type reply struct {
	list *clientv3.MemberListResponse
	err  error
	// accepted says that the member's port took a connection.
	accepted bool
}

// others are the addresses of members but for own, the pod's.
func others(members, own string) ([]*url.URL, error) {
	var found []*url.URL
	for member := range strings.SplitSeq(members, ",") {
		u, err := address("--members", member, "https")
		if err != nil {
			return nil, err
		}
		if member != own {
			found = append(found, u)
		}
	}
	return found, nil
}

// ask returns the list of the first member that answers, and none says that nobody does, which a port that accepts leaves open for a while.
// The question is all that the helper sends to another member.
func (h *Helper) ask(ctx context.Context) (list *clientv3.MemberListResponse, none bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	replies := make(chan reply, len(h.others))
	for _, member := range h.others {
		go func() { replies <- h.question(ctx, member) }()
	}
	h.silent++
	accepted := false
	var errs []error
	for range h.others {
		r := <-replies
		if r.err == nil {
			h.silent = 0
			return r.list, false
		}
		accepted = accepted || r.accepted
		errs = append(errs, r.err)
	}
	if h.silent == 1 {
		h.log.InfoContext(ctx, "no member answers", "error", errors.Join(errs...))
	}
	return nil, !accepted || h.silent >= patience
}

func (h *Helper) question(ctx context.Context, member *url.URL) reply {
	conn, err := (&net.Dialer{Timeout: h.times.dial}).DialContext(ctx, "tcp", member.Host)
	if err != nil {
		return reply{err: err}
	}
	defer func() { _ = conn.Close() }()
	list, err := h.list(ctx, member, conn)
	return reply{list: list, err: err, accepted: true}
}

func (h *Helper) list(ctx context.Context, member *url.URL, conn net.Conn) (*clientv3.MemberListResponse, error) {
	credentials, err := h.tls.ClientConfig()
	if err != nil {
		return nil, err
	}
	client, err := over(conn, member, credentials)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(ctx, h.times.list)
	defer cancel()
	// Without clientv3.WithSerializable a member answers only once its leader has heard from a quorum
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L1675-L1680).
	// Where one voter is left, a leader asks nobody: that voter, or, for the second before it ends, one that was just removed
	// (https://github.com/etcd-io/raft/blob/v3.7.0/raft.go#L1354-L1361,
	// https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L1213-L1215).
	return client.MemberList(ctx)
}

// over is a client of the etcd behind conn, without TLS where credentials is nil.
func over(conn net.Conn, etcd *url.URL, credentials *tls.Config) (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{
		Endpoints: []string{etcd.String()}, TLS: credentials, Logger: zap.NewNop(),
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return conn, nil })},
	})
}

// at is the member whose peer address is the pod's: one that was added and has never run has no name.
func (h *Helper) at(members []*etcdserverpb.Member) *etcdserverpb.Member {
	i := slices.IndexFunc(members, func(m *etcdserverpb.Member) bool { return slices.Contains(m.GetPeerURLs(), h.peer) })
	if i < 0 {
		return nil
	}
	return members[i]
}

// initialCluster is etcd's --initial-cluster for the member me of members.
func (h *Helper) initialCluster(members []*etcdserverpb.Member, me *etcdserverpb.Member) string {
	pairs := make([]string, 0, len(members))
	for _, m := range members {
		name := m.GetName()
		switch {
		case m == me:
			name = h.name
		case name == "":
			name = "unstarted-" + etcdpage.ID(m.GetID()).String()
		}
		pairs = append(pairs, name+"="+m.GetPeerURLs()[0])
	}
	return strings.Join(pairs, ",")
}
