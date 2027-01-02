// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// tell has the cluster change its members, its leader or its alarms, and asks the next voter where one refuses since it misses its peers.
func (r *Reconciler) tell(ctx context.Context, read *reading, s step, now time.Time) (refused, err error) {
	log := logf.FromContext(ctx)
	key := client.ObjectKeyFromObject(read.cp)
	if s.do == addLearner {
		r.note(key, func(m *memory) { m.members[s.of].asked = now })
	}
	for _, at := range s.ask {
		log.Info("an etcd member is asked for a change", "pod", read.podName(at), "change", s.asks(read))
		err := r.at(ctx, read, at, func(ctx context.Context, etcd *clientv3.Client) error { return s.call(ctx, read, etcd) })
		switch {
		case err == nil:
			if s.do == remove {
				// By one more entry the last voter but one learns of the removal, and where this fails the next pass lists them.
				err := r.Etcd.ListAlarms(ctx, read.cp.Name, read.set, read.members[at].pod)
				r.logs.Of(key).Info(ctx, now, "list the alarms of the etcd cluster", err, "pod", read.podName(at))
			}
			return nil, nil
		case !refusal(err):
			return nil, fmt.Errorf("ask the etcd in Pod %s to %s: %w", read.podName(at), s.asks(read), err)
		}
		refused = err
		if !errors.Is(err, rpctypes.ErrUnhealthy) {
			break
		}
	}
	if s.do == addLearner {
		r.note(key, func(m *memory) {
			if !errors.Is(refused, rpctypes.ErrUnhealthy) {
				m.refused = time.Time{}
			} else if m.refused.IsZero() {
				m.refused = now
			}
		})
	}
	return refused, nil
}

func (s step) asks(read *reading) string {
	pod := "Pod " + read.podName(s.of)
	switch s.do {
	case addLearner:
		return "add " + pod + " as a learner"
	case promote:
		return "let " + pod + " vote"
	case remove:
		return "remove " + pod
	case moveLeader:
		return "hand leadership on to Pod " + read.podName(s.to)
	default:
		return fmt.Sprintf("disarm the alarm %s of the member %s", s.alarm.Type, s.alarm.Member)
	}
}

func (s step) call(ctx context.Context, read *reading, etcd *clientv3.Client) error {
	var err error
	switch s.do {
	case addLearner:
		_, err = etcd.MemberAddAsLearner(ctx, []string{read.peerURL(s.of)})
	case promote:
		_, err = etcd.MemberPromote(ctx, uint64(read.listed(s.of).ID))
	case remove:
		_, err = etcd.MemberRemove(ctx, uint64(read.listed(s.of).ID))
	case moveLeader:
		_, err = etcd.MoveLeader(ctx, uint64(read.listed(s.to).ID))
	default:
		_, err = etcd.AlarmDisarm(ctx, &clientv3.AlarmMember{MemberID: uint64(s.alarm.Member), Alarm: etcdserverpb.AlarmType(etcdserverpb.AlarmType_value[s.alarm.Type])})
	}
	return err
}

// refusal is an answer by which etcd has changed nothing, and any other error leaves that open
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/v3rpc/util.go#L34-L76).
func refusal(err error) bool {
	if errors.Is(err, rpctypes.ErrUnhealthy) {
		return true
	}
	answer, ok := errors.AsType[rpctypes.EtcdError](err)
	return ok && (answer.Code() == codes.FailedPrecondition || answer.Code() == codes.NotFound)
}

func (r *Reconciler) at(ctx context.Context, read *reading, i int, call func(context.Context, *clientv3.Client) error) error {
	etcd, err := r.Etcd.Connect(ctx, read.cp.Name, read.set, read.members[i].pod)
	if err != nil {
		return err
	}
	defer func() { _ = etcd.Close() }()
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	return call(ctx, etcd)
}

func (r *Reconciler) note(key types.NamespacedName, change func(*memory)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.remembered[key]
	change(&m)
	r.remembered[key] = m
}
