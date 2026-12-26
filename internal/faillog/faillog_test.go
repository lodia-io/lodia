// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package faillog_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.lodia.io/lodia/internal/faillog"
)

func into(t *testing.T, lines *[]string) context.Context {
	t.Helper()
	return logf.IntoContext(t.Context(), funcr.New(func(_, args string) { *lines = append(*lines, args) }, funcr.Options{}))
}

func TestAStepIsWrittenAtOnceThenWhereItsCauseChangesOnceAMinuteAtMostAndElseEveryTenMinutes(t *testing.T) {
	refused, gone := errors.New("dial tcp 10.0.0.1:443: connect: connection refused"), errors.New("dial tcp 10.0.0.1:443: connect: no route to host")
	var lines []string
	ctx, start := into(t, &lines), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var log faillog.Log
	for _, c := range []struct {
		after time.Duration
		err   error
		want  int
	}{
		{0, nil, 0},
		{0, refused, 1},
		{5 * time.Second, refused, 1},
		{59 * time.Second, gone, 1},
		{time.Minute, gone, 2},
		{2 * time.Minute, gone, 2},
		{11*time.Minute - time.Second, gone, 2},
		{11 * time.Minute, gone, 3},
		{12 * time.Minute, nil, 3},
		{13 * time.Minute, gone, 4},
		{13*time.Minute + 5*time.Second, nil, 4},
		{13*time.Minute + 10*time.Second, gone, 4},
		{14 * time.Minute, gone, 5},
	} {
		log.Info(ctx, start.Add(c.after), "read the Lease", c.err)
		if len(lines) != c.want {
			t.Fatalf("after %s and the outcome %v the log has %d lines, want %d: %q", c.after, c.err, len(lines), c.want, lines)
		}
	}
}

func TestACauseThatDiffersOnlyInWhatPassesIsTheSame(t *testing.T) {
	var lines []string
	ctx, start := into(t, &lines), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var log faillog.Log
	log.Info(ctx, start, "read the Lease", errors.New("read tcp 10.1.0.7:50112->10.0.0.1:443: protocol error"))
	log.Info(ctx, start.Add(5*time.Minute), "read the Lease", errors.New("read tcp 10.1.0.7:50344->10.0.0.1:443: protocol error"))
	if len(lines) != 1 {
		t.Errorf("another source port wrote another line: %q", lines)
	}
}

func TestALineHasTheCauseAndTheValuesOfItsStepAtTheLevelThatItIsWrittenAt(t *testing.T) {
	var lines []string
	ctx, now := into(t, &lines), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var log faillog.Log
	log.Info(ctx, now, "read the Lease", errors.New("timed out"), "lease", "kube-scheduler")
	log.Error(ctx, now, "sample the nodes", errors.New("timed out"), "tenant", "dev")
	if want := []string{
		`"level"=0 "msg"="read the Lease" "lease"="kube-scheduler" "error"="timed out"`,
		`"msg"="sample the nodes" "error"="timed out" "tenant"="dev"`,
	}; !slices.Equal(lines, want) {
		t.Errorf("the log has %q, want %q", lines, want)
	}
}

func TestEachStepAndEachObjectHasLinesOfItsOwnUntilTheObjectIsForgotten(t *testing.T) {
	var lines []string
	ctx, now := into(t, &lines), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var logs faillog.Logs
	dev, other := types.NamespacedName{Namespace: "team-a", Name: "dev"}, types.NamespacedName{Namespace: "team-b", Name: "dev"}
	write := func(key types.NamespacedName, lease string, err error, want int) {
		t.Helper()
		logs.Of(key).Info(ctx, now, "read a Lease", err, "lease", lease)
		if len(lines) != want {
			t.Fatalf("after Lease %s of %s the log has %d lines, want %d: %q", lease, key, len(lines), want, lines)
		}
	}
	failed := errors.New("timed out")
	write(dev, "a", failed, 1)
	write(dev, "b", failed, 2)
	write(other, "a", failed, 3)
	write(dev, "b", nil, 3)
	now = now.Add(2 * time.Minute)
	write(dev, "a", failed, 3)
	write(dev, "b", failed, 4)
	logs.Forget(dev)
	write(dev, "a", failed, 5)
	write(other, "a", failed, 5)
}
