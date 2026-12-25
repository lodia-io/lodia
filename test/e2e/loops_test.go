// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

const unknownFromCI = `status 500 Internal Server Error, Retry-After "", body "{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"metadata\":{},\"status\":\"Failure\",\"message\":\"rpc error: code = Unknown desc = unexpected HTTP status code received from server: 200 (OK); malformed header: missing HTTP content-type\",\"code\":500}\n"`

func answered(status, retryAfter, message string, code int) string {
	body := fmt.Sprintf(`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":%q,"code":%d}`+"\n", message, code)
	return fmt.Sprintf("status %s, Retry-After %q, body %q", status, retryAfter, body)
}

type lost struct {
	mode string
	n    int64
	err  string
}

func step(where string, failedBefore int64, failures ...lost) loopRead {
	start := time.Date(2026, 11, 13, 13, 13, 48, 0, time.UTC)
	r := loopRead{
		where:  where,
		before: loopCounts{Time: start, Fresh: loopTally{OK: 1000, Failed: failedBefore}, Reused: loopTally{OK: 1000, Failed: failedBefore}},
		after:  loopCounts{Time: start.Add(30 * time.Second), Fresh: loopTally{OK: 1300, Failed: failedBefore}, Reused: loopTally{OK: 1300, Failed: failedBefore}},
	}
	var log strings.Builder
	if failedBefore > 0 {
		fmt.Fprintf(&log, "failed %s fresh %d: %s\n", start.Add(-time.Minute).Format(time.RFC3339Nano), failedBefore, answered("500 Internal Server Error", "", "etcdserver: leader changed", 500))
	}
	for _, f := range failures {
		if f.mode == "fresh" {
			r.after.Fresh.Failed++
		} else {
			r.after.Reused.Failed++
		}
		if f.n > 0 {
			fmt.Fprintf(&log, "failed %s %s %d: %s\n", start.Add(time.Second).Format(time.RFC3339Nano), f.mode, f.n, f.err)
		}
	}
	r.log = log.String()
	return r
}

func TestTheEtcdStepToleratesOneRequestOnEachKindOfConnectionLostToACallEtcdEndedWithoutAStatusAndTheAPIServerStepNone(t *testing.T) {
	internal := answered("500 Internal Server Error", "", endedWithoutStatus[0], 500)
	unknown := answered("500 Internal Server Error", "", endedWithoutStatus[1], 500)
	if unknown != unknownFromCI {
		t.Fatalf("the Unknown error as test/apiloop prints it is\n%s\nnot as run 43430828031 logged it:\n%s", unknown, unknownFromCI)
	}
	outside, inside := "outside the tenant", "inside the tenant"
	later := step(inside, 0)
	later.log += fmt.Sprintf("failed %s fresh 1: context deadline exceeded\n", later.after.Time.Add(time.Second).Format(time.RFC3339Nano))
	cases := []struct {
		name      string
		reads     []loopRead
		tolerated []string
		want      string
		tolerates int
	}{
		{"no request lost in the etcd step", []loopRead{step(outside, 1), step(inside, 0)}, endedWithoutStatus, "", 0},
		{"no request lost in the API server step", []loopRead{step(outside, 1), step(inside, 0)}, nil, "", 0},
		{"a failure after the step's counts", []loopRead{step(outside, 1), later}, nil, "", 0},
		{"server closed the stream without sending trailers", []loopRead{step(outside, 1, lost{"reused", 2, internal}), step(inside, 0)}, endedWithoutStatus, "", 1},
		{"missing HTTP content-type", []loopRead{step(outside, 1, lost{"fresh", 2, unknownFromCI}), step(inside, 0)}, endedWithoutStatus, "", 1},
		{"one in each loop", []loopRead{step(outside, 1, lost{"reused", 2, internal}), step(inside, 0, lost{"reused", 1, unknown})}, endedWithoutStatus, "", 2},
		{"another error", []loopRead{step(outside, 1), step(inside, 0, lost{"fresh", 1, answered("500 Internal Server Error", "", "etcdserver: leader changed", 500)})}, endedWithoutStatus, "inside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"another code with a tolerated description", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", "rpc error: code = Unavailable desc = server closed the stream without sending trailers", 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"another rpc error", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", "rpc error: code = Unavailable desc = error reading from server: EOF", 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"a tolerated message inside a longer one", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", "etcd: "+endedWithoutStatus[0]+"; retrying", 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"a message that starts with a tolerated one", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", endedWithoutStatus[0]+"; retrying", 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"a message that ends with a tolerated one", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", "etcd: "+endedWithoutStatus[1], 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"a tolerated code with another description", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", "rpc error: code = Internal desc = transport is closing", 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"a tolerated message in other case", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", strings.ToUpper(endedWithoutStatus[0]), 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"a tolerated message with a line feed after it", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "", endedWithoutStatus[1]+"\n", 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"a tolerated request in one loop and another error in the other", []loopRead{step(outside, 1, lost{"reused", 2, internal}), step(inside, 0, lost{"fresh", 1, answered("503 Service Unavailable", "", endedWithoutStatus[0], 503)})}, endedWithoutStatus, "inside the tenant on new connections: 1 requests failed; the step tolerates one", 1},
		{"another error in one loop and a tolerated request in the other", []loopRead{step(outside, 1, lost{"fresh", 2, answered("503 Service Unavailable", "", endedWithoutStatus[0], 503)}), step(inside, 0, lost{"reused", 1, unknown})}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 1},
		{"a timeout", []loopRead{step(outside, 1, lost{"fresh", 2, "context deadline exceeded"}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"the message answered 503", []loopRead{step(outside, 1, lost{"fresh", 2, answered("503 Service Unavailable", "", endedWithoutStatus[0], 503)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"the message with a Retry-After", []loopRead{step(outside, 1, lost{"fresh", 2, answered("500 Internal Server Error", "1", endedWithoutStatus[0], 500)}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 1 requests failed; the step tolerates one", 0},
		{"one on each kind of connection", []loopRead{step(outside, 1, lost{"fresh", 2, internal}, lost{"reused", 2, unknown}), step(inside, 0)}, endedWithoutStatus, "", 2},
		{"two on one kind of connection", []loopRead{step(outside, 1, lost{"fresh", 2, internal}, lost{"fresh", 3, unknown}), step(inside, 0)}, endedWithoutStatus, "outside the tenant on new connections: 2 requests failed; the step tolerates one", 0},
		{"two on one kind of connection and one on the other", []loopRead{step(outside, 1), step(inside, 0, lost{"reused", 1, unknown}, lost{"reused", 2, internal}, lost{"fresh", 1, internal})}, endedWithoutStatus, "inside the tenant on reused connections: 2 requests failed; the step tolerates one", 1},
		{"one in the API server step", []loopRead{step(outside, 1, lost{"fresh", 2, internal}), step(inside, 0)}, nil, "outside the tenant on new connections: 1 requests failed; the step tolerates none", 0},
		{"one the log does not hold", []loopRead{step(outside, 1, lost{"fresh", 0, ""}), step(inside, 0)}, endedWithoutStatus, "1 failed, and the log holds 0 of them", 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			report, faults := judgeLoops(c.reads, c.tolerated)
			switch got := strings.Join(faults, "\n"); {
			case c.want == "" && got != "":
				t.Fatalf("want the step to pass, got %s", got)
			case c.want != "" && !strings.Contains(got, c.want):
				t.Fatalf("want a fault with %q, got %q", c.want, got)
			}
			tolerated := len(slices.DeleteFunc(slices.Clone(report), func(line string) bool {
				return !strings.HasPrefix(line, "the step tolerates one failed request")
			}))
			if tolerated != c.tolerates || len(report) < 2*len(c.reads) {
				t.Fatalf("the report tolerates %d failed requests, want %d, in %d lines for %d loops: %q", tolerated, c.tolerates, len(report), len(c.reads), report)
			}
		})
	}
}

func TestTheLongestGapIsTheTimeInWhichTheAnswersStoodStill(t *testing.T) {
	start := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
	var log strings.Builder
	for second, ok := range [][2]int64{{0, 0}, {0, 0}, {0, 0}, {5, 10}, {15, 20}, {15, 30}, {15, 40}, {15, 50}, {20, 60}, {30, 70}, {40, 70}, {50, 70}} {
		fmt.Fprintf(&log, "failed %s fresh 1: context deadline exceeded\ncounts {\"time\":%q,\"fresh\":{\"ok\":%d},\"reused\":{\"ok\":%d}}\n", start.Format(time.RFC3339Nano), start.Add(time.Duration(second)*time.Second).Format(time.RFC3339Nano), ok[0], ok[1])
	}
	for mode, want := range map[string]time.Duration{"fresh": 4 * time.Second, "reused": 2 * time.Second} {
		if got, err := longestGap(log.String(), mode); err != nil || got != want {
			t.Errorf("the longest gap on %s connections is %s and %v, want %s", mode, got, err, want)
		}
	}
}

func TestAStepWithFewerAnswersThanTheRateSendsOrAnEmptySliceFails(t *testing.T) {
	slow := step("outside the tenant", 0)
	slow.after.Reused.OK = slow.before.Reused.OK + 284
	empty := step("inside the tenant", 0)
	empty.after.Fresh.Empty = 1
	for name, r := range map[string]loopRead{"284 of 300 answered": slow, "one empty slice": empty} {
		t.Run(name, func(t *testing.T) {
			if _, faults := judgeLoops([]loopRead{r}, endedWithoutStatus); len(faults) != 1 {
				t.Fatalf("want one fault, got %q", faults)
			}
		})
	}
}
