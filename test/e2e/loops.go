// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	apiLoopRate    = 10
	apiLoopTimeout = 5 * time.Second
)

// endedWithoutStatus are the errors that the API server's etcd client has for a call that etcd ended without a gRPC status (gate G2, todo.md).
// Over TLS etcd serves gRPC under its HTTP server, and so stops it without grace
// (https://github.com/etcd-io/etcd/blob/v3.5.27/server/embed/etcd.go#L482-L488).
// The HTTP server then ends the open calls, after gRPC's headers or with a bare 200, for which grpc-go has these words
// (https://github.com/grpc/grpc-go/blob/v1.82.1/internal/transport/http2_client.go#L1264-L1271,
// https://github.com/grpc/grpc-go/blob/v1.82.1/internal/transport/http2_client.go#L1562-L1611).
// The client repeats a read only on Unavailable
// (https://github.com/etcd-io/etcd/blob/v3.7.0/client/v3/retry.go#L54-L75),
// so the API server answers 500.
var endedWithoutStatus = []string{
	"rpc error: code = Internal desc = server closed the stream without sending trailers",
	"rpc error: code = Unknown desc = unexpected HTTP status code received from server: 200 (OK); malformed header: missing HTTP content-type",
}

type loopTally struct {
	OK      int64 `json:"ok"`
	Failed  int64 `json:"failed"`
	Empty   int64 `json:"empty"`
	Retried int64 `json:"retried"`
}

type loopCounts struct {
	Time   time.Time `json:"time"`
	Fresh  loopTally `json:"fresh"`
	Reused loopTally `json:"reused"`
}

func (c loopCounts) of(mode string) loopTally {
	if mode == "fresh" {
		return c.Fresh
	}
	return c.Reused
}

type loopRead struct {
	where         string
	before, after loopCounts
	log           string
}

// judgeLoops lets one failed request on each kind of connection pass, if tolerated names its message.
// A loop sends one on both at the same moment, so one stop of etcd can end two.
func judgeLoops(reads []loopRead, tolerated []string) (report, faults []string) {
	for _, r := range reads {
		seconds := r.after.Time.Sub(r.before.Time).Seconds()
		expected := apiLoopRate * seconds
		for _, mode := range []struct {
			name, key     string
			before, after loopTally
		}{{"new connections", "fresh", r.before.Fresh, r.after.Fresh}, {"reused connections", "reused", r.before.Reused, r.after.Reused}} {
			ok, failed, empty, retried := mode.after.OK-mode.before.OK, mode.after.Failed-mode.before.Failed, mode.after.Empty-mode.before.Empty, mode.after.Retried-mode.before.Retried
			report = append(report, fmt.Sprintf("%s on %s, over %.0fs: %d answered of %.0f sent at %d per second, %d failed, %d found the kubernetes EndpointSlice empty, %d followed a Retry-After", r.where, mode.name, seconds, ok, expected, apiLoopRate, failed, empty, retried))
			if empty != 0 || float64(ok) < 0.95*expected {
				faults = append(faults, fmt.Sprintf("%s on %s: %d found the EndpointSlice empty; %d answered, want at least 95%% of %.0f", r.where, mode.name, empty, ok, expected))
			}
			lost := failures(r.log, mode.key, mode.before.Failed, mode.after.Failed)
			if int64(len(lost)) != failed {
				faults = append(faults, fmt.Sprintf("%s on %s: %d failed, and the log holds %d of them", r.where, mode.name, failed, len(lost)))
			}
			switch {
			case len(lost) == 0:
			case len(lost) == 1 && tolerable(lost[0], tolerated):
				report = append(report, fmt.Sprintf("the step tolerates one failed request of %s on %s, a call etcd ended without a status: %s", r.where, mode.name, lost[0]))
			case len(tolerated) == 0:
				faults = append(faults, fmt.Sprintf("%s on %s: %d requests failed; the step tolerates none:\n%s", r.where, mode.name, len(lost), strings.Join(lost, "\n")))
			default:
				faults = append(faults, fmt.Sprintf("%s on %s: %d requests failed; the step tolerates one, answered 500 with one of %q:\n%s", r.where, mode.name, len(lost), tolerated, strings.Join(lost, "\n")))
			}
		}
	}
	return report, faults
}

// longestGap is the longest time that a loop went without an answer, to a second, by the counts that it prints.
func longestGap(log, mode string) (time.Duration, error) {
	var longest time.Duration
	var rose loopCounts
	for line := range strings.Lines(log) {
		raw, ok := strings.CutPrefix(line, "counts ")
		if !ok {
			continue
		}
		var counts loopCounts
		if err := json.Unmarshal([]byte(raw), &counts); err != nil {
			return 0, err
		}
		if rose.of(mode).OK > 0 {
			longest = max(longest, counts.Time.Sub(rose.Time))
		}
		if counts.of(mode).OK > rose.of(mode).OK {
			rose = counts
		}
	}
	return longest, nil
}

// failures reads the lines of test/apiloop for the failures numbered after from and up to to.
func failures(log, mode string, from, to int64) []string {
	var errs []string
	for line := range strings.Lines(log) {
		rest, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "failed ")
		if !ok {
			continue
		}
		fields := strings.SplitN(rest, " ", 3)
		if len(fields) != 3 || fields[1] != mode {
			continue
		}
		number, err, ok := strings.Cut(fields[2], ": ")
		if n, parseErr := strconv.ParseInt(number, 10, 64); ok && parseErr == nil && n > from && n <= to {
			errs = append(errs, err)
		}
	}
	return errs
}

func tolerable(err string, tolerated []string) bool {
	quoted, ok := strings.CutPrefix(err, `status 500 Internal Server Error, Retry-After "", body `)
	if !ok {
		return false
	}
	body, unquoteErr := strconv.Unquote(quoted)
	if unquoteErr != nil {
		return false
	}
	var status metav1.Status
	if json.Unmarshal([]byte(body), &status) != nil {
		return false
	}
	return slices.Contains(tolerated, status.Message)
}
