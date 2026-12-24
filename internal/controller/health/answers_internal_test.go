// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"testing"

	"k8s.io/utils/ptr"

	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/tenantclient"
)

type heapPeaks struct{ live, inUse uint64 }

func measureLiveHeap(run func()) heapPeaks {
	defer debug.SetGCPercent(debug.SetGCPercent(5))
	samples := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}}
	read := func() (live, inUse uint64) {
		metrics.Read(samples)
		return samples[0].Value.Uint64(), samples[1].Value.Uint64()
	}
	runtime.GC()
	baseLive, baseInUse := read()
	var peaks heapPeaks
	done := make(chan struct{})
	var sampler sync.WaitGroup
	sampler.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
			}
			live, inUse := read()
			peaks.live = max(peaks.live, live-min(live, baseLive))
			peaks.inUse = max(peaks.inUse, inUse-min(inUse, baseInUse))
		}
	})
	run()
	close(done)
	sampler.Wait()
	return peaks
}

func fill(size int, head, tail string) []byte {
	const element = `{}`
	n := (size - len(head) - len(tail) + 1) / (len(element) + 1)
	var out bytes.Buffer
	out.Grow(size)
	out.WriteString(head)
	for i := range n {
		if i > 0 {
			out.WriteByte(',')
		}
		out.WriteString(element)
	}
	out.WriteString(tail)
	return out.Bytes()
}

func escaped(size int, head, tail string) []byte {
	return []byte(head + strings.Repeat("a", size-len(head)-len(tail)-len(`\n`)) + `\n` + tail)
}

func zeros(size int, head, tail string) []byte {
	return []byte(head + strings.Repeat("0", size-len(head)-len(tail)) + tail)
}

func invalid(size int, head, tail string) []byte {
	return append(append([]byte(head), bytes.Repeat([]byte{0xff}, size-len(head)-len(tail))...), tail...)
}

func escapedKey(raw int) []byte {
	return []byte(`{"metadata":{},"items":[],"` + strings.Repeat(`\n`, raw/2) + `":0}`)
}

func leaseStop(field string, most int) string {
	return fmt.Sprintf("kept 0, stopped %q, error <nil>", fmt.Sprintf("%s in the Leases of kube-node-lease is longer than %d bytes", field, most))
}

func nodeStop(field string, most int) string {
	return fmt.Sprintf("kept 0, stopped %q, error <nil>", fmt.Sprintf("%s in the Nodes is longer than %d bytes", field, most))
}

func padding(size int, head, tail string) []byte {
	return []byte(head + strings.Repeat("a", size-len(head)-len(tail)) + tail)
}

type amplifier struct {
	name   string
	status int
	body   []byte
	read   func(context.Context, *tenant, *NodesReconciler) string
	want   string
}

func readLeases(ctx context.Context, t *tenant, r *NodesReconciler) string {
	kept, stop, err := r.listLeases(ctx, t)
	return fmt.Sprintf("kept %d, stopped %q, error %v", len(kept), stop, err)
}

func readNodes(ctx context.Context, t *tenant, r *NodesReconciler) string {
	kept, stop, err := r.listNodes(ctx, t)
	return fmt.Sprintf("kept %d, stopped %q, error %v", len(kept), stop, err)
}

func readFirstPage[T any](path string, element func([]byte) (T, error)) func(context.Context, *tenant, *NodesReconciler) string {
	return func(ctx context.Context, t *tenant, _ *NodesReconciler) string {
		_, err := firstPage(ctx, t, path, element)
		return fmt.Sprintf("error %v", err)
	}
}

func readWebhooks(path string) func(context.Context, *tenant, *NodesReconciler) string {
	return func(ctx context.Context, t *tenant, _ *NodesReconciler) string {
		found, err := outsideWebhooks(ctx, t, path)
		return fmt.Sprintf("named %d, more %t, error %v", found.n, found.more, err)
	}
}

func readLeaderHolder(ctx context.Context, t *tenant, _ *NodesReconciler) string {
	lease, err := t.getLease(ctx, "kube-controller-manager")
	if err != nil {
		return fmt.Sprintf("error %v", err)
	}
	return fmt.Sprintf("holder of %d bytes", len(ptr.Deref(lease.Spec.HolderIdentity, "")))
}

func readLeaderError(ctx context.Context, t *tenant, _ *NodesReconciler) string {
	_, err := t.getLease(ctx, "kube-controller-manager")
	return fmt.Sprintf("error of %d bytes", len(err.Error()))
}

func readLeader(ctx context.Context, t *tenant, _ *NodesReconciler) string {
	lease, err := t.getLease(ctx, "kube-controller-manager")
	if err != nil {
		return fmt.Sprintf("error %v", err)
	}
	return fmt.Sprintf("holder %q", ptr.Deref(lease.Spec.HolderIdentity, ""))
}

func readPatched(ctx context.Context, t *tenant, _ *NodesReconciler) string {
	lease, err := t.patchLease(ctx, []byte(`{}`))
	if err != nil {
		return fmt.Sprintf("error %v", err)
	}
	return fmt.Sprintf("holder %q", ptr.Deref(lease.Spec.HolderIdentity, ""))
}

func amplifiers(size int) []amplifier {
	items := fill(size, `{"items":[`, `]}`)
	managed := func(rest string) []byte {
		return fill(size, `{"items":[{"metadata":{"name":"n","resourceVersion":"1","managedFields":[`, `]}`+rest+`}]}`)
	}
	object := func(rest string) []byte {
		return fill(size, `{"metadata":{"resourceVersion":"1","managedFields":[`, `]}`+rest+`}`)
	}
	const (
		overItems   = "error " + "the response has more elements in an array than Lodia reads"
		leaseHolder = `holder "h"`
	)
	return []amplifier{
		{"a page of Leases of empty items", 200, items, readLeases, `kept 500, stopped "a page of the Leases of kube-node-lease holds more than 500 items", error <nil>`},
		{"a page of Nodes of empty items", 200, items, readNodes, `kept 100, stopped "a page of the Nodes holds more than 100 items", error <nil>`},
		{"a Lease with empty managedFields", 200, managed(``), readLeases, `kept 1, stopped "", error <nil>`},
		{"a Node with empty managedFields", 200, managed(`,"status":{"conditions":[{"type":"Ready","status":"True"}]}`), readNodes, `kept 1, stopped "", error <nil>`},
		{"a Node with empty conditions", 200, fill(size, `{"items":[{"metadata":{"name":"n"},"status":{"conditions":[`, `]}}]}`), readNodes, `kept 0, stopped "a Node has more than 64 conditions", error <nil>`},
		{"a leader Lease with empty managedFields", 200, object(`,"spec":{"holderIdentity":"h"}`), readLeader, leaseHolder},
		{"an answer to a patch with empty managedFields", 200, object(`,"spec":{"holderIdentity":"h"}`), readPatched, leaseHolder},
		{"a failed request with empty causes", 500, fill(size, `{"kind":"Status","status":"Failure","reason":"InternalError","code":500,"message":"m","details":{"causes":[`, `]}}`), readLeader, "error m"},
		{"a list of Services of empty items", 200, items, readFirstPage("/api/v1/services", serviceOf), overItems},
		{"a list of PersistentVolumes of empty items", 200, items, readFirstPage("/api/v1/persistentvolumes", persistentVolumeOf), overItems},
		{"a list of PersistentVolumeClaims of empty items", 200, items, readFirstPage("/api/v1/persistentvolumeclaims", persistentVolumeClaimOf), overItems},
		{"a list of webhook configurations of empty items", 200, items, readWebhooks("/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations"), "named 0, more false, " + overItems},
		{"a webhook configuration with empty webhooks", 200, fill(size, `{"items":[{"metadata":{"name":"c"},"webhooks":[`, `]}]}`), readWebhooks("/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations"), "named 0, more false, error read the response: " + strings.TrimPrefix(overItems, "error ")},
		{"a list of APIServices of empty items", 200, items, readFirstPage("/apis/apiregistration.k8s.io/v1/apiservices", apiServiceOf), overItems},
		{"a list of CronJobs of empty items", 200, items, readFirstPage("/apis/batch/v1/cronjobs", cronJobOf), overItems},
		{"a page of Leases of one Lease padded", 200, padding(size, `{"metadata":{},"items":[{"metadata":{"name":"n","resourceVersion":"1","annotations":{"pad":"`, `"}}}]}`), readLeases, `kept 1, stopped "", error <nil>`},
		{"a leader Lease padded", 200, padding(size, `{"metadata":{"resourceVersion":"1","annotations":{"pad":"`, `"}},"spec":{"holderIdentity":"h"}}`), readLeader, leaseHolder},
		{"a Lease with a resourceVersion of escapes", 200, escaped(size, `{"metadata":{},"items":[{"metadata":{"name":"n","resourceVersion":"`, `"}}]}`), readLeases, leaseStop("metadata.resourceVersion", 64)},
		{"a Lease named with escapes", 200, escaped(size, `{"metadata":{},"items":[{"metadata":{"name":"`, `"}}]}`), readLeases, leaseStop("metadata.name", 2048)},
		{"a Lease named with invalid UTF-8", 200, invalid(size, `{"metadata":{},"items":[{"metadata":{"name":"`, `"}}]}`), readLeases, leaseStop("metadata.name", 2048)},
		{"a page of Leases with a continue token of escapes", 200, escaped(size, `{"metadata":{"continue":"`, `"},"items":[]}`), readLeases, leaseStop("metadata.continue", 4096)},
		{"a page of Leases with a continue token of invalid UTF-8", 200, invalid(size, `{"metadata":{"continue":"`, `"},"items":[]}`), readLeases, leaseStop("metadata.continue", 4096)},
		{"a page of Leases with a key of invalid UTF-8", 200, invalid(size, `{"metadata":{},"items":[],"`, `":0}`), readLeases, `kept 0, stopped "", error <nil>`},
		{"a page of Leases with a key of letters", 200, padding(size, `{"metadata":{},"items":[],"`, `":0}`), readLeases, `kept 0, stopped "", error <nil>`},
		{"a page of Leases with a key of escapes", 200, escaped(size, `{"metadata":{},"items":[],"`, `":0}`), readLeases, `kept 0, stopped "", error <nil>`},
		{"a page of Leases with a key of escapes at the bound", 200, escapedKey(jsonscan.MaxKey), readLeases, `kept 0, stopped "", error <nil>`},
		{"a page of Leases with a key of one escape and then invalid UTF-8", 200, invalid(size, `{"metadata":{},"items":[],"\n`, `":0}`), readLeases, `kept 0, stopped "", error <nil>`},
		{"a page of Leases of one Lease padded with invalid UTF-8", 200, invalid(size, `{"metadata":{},"items":[{"metadata":{"name":"n","resourceVersion":"1","annotations":{"pad":"`, `"}}}]}`), readLeases, `kept 1, stopped "", error <nil>`},
		{"a Node with a kubelet version of escapes", 200, escaped(size, `{"metadata":{},"items":[{"metadata":{"name":"n"},"status":{"nodeInfo":{"kubeletVersion":"`, `"}}}]}`), readNodes, nodeStop("status.nodeInfo.kubeletVersion", 384)},
		{"a Node named with escapes", 200, escaped(size, `{"metadata":{},"items":[{"metadata":{"name":"`, `"}}]}`), readNodes, nodeStop("metadata.name", 2048)},
		{"a Node named with invalid UTF-8", 200, invalid(size, `{"metadata":{},"items":[{"metadata":{"name":"`, `"}}]}`), readNodes, nodeStop("metadata.name", 2048)},
		{"a Node whose condition has a time of letters", 200, padding(size, `{"metadata":{},"items":[{"metadata":{"name":"n"},"status":{"conditions":[{"type":"Ready","status":"True","lastTransitionTime":"`, `"}]}}]}`), readNodes, nodeStop("status.conditions.lastTransitionTime", 64)},
		{"a Node whose condition has a time of invalid UTF-8", 200, invalid(size, `{"metadata":{},"items":[{"metadata":{"name":"n"},"status":{"conditions":[{"type":"Ready","status":"True","lastTransitionTime":"`, `"}]}}]}`), readNodes, nodeStop("status.conditions.lastTransitionTime", 64)},
		{"a Node whose condition has a time that is no time", 200, []byte(`{"metadata":{},"items":[{"metadata":{"name":"n"},"status":{"conditions":[{"type":"Ready","status":"True","lastTransitionTime":"` + strings.Repeat("a", 64) + `"}]}}]}`), readNodes, `kept 0, stopped "", error read the response: status.conditions.lastTransitionTime is not a time`},
		{"a Node whose deletionTimestamp is no time", 200, []byte(`{"metadata":{},"items":[{"metadata":{"name":"n","deletionTimestamp":true}}]}`), readNodes, `kept 0, stopped "", error read the response: metadata.deletionTimestamp is not a time`},
		{"a Node whose unschedulable is no boolean", 200, []byte(`{"metadata":{},"items":[{"metadata":{"name":"n"},"spec":{"unschedulable":"true"}}]}`), readNodes, `kept 0, stopped "", error read the response: spec.unschedulable is not a boolean`},
		{"a Node whose other condition has a time of letters", 200, padding(size, `{"metadata":{},"items":[{"metadata":{"name":"n"},"status":{"conditions":[{"type":"MemoryPressure","status":"False","lastTransitionTime":"`, `"}]}}]}`), readNodes, `kept 1, stopped "", error <nil>`},
		{"a leader Lease with a holder of escapes", 200, escaped(size, `{"metadata":{"resourceVersion":"1"},"spec":{"holderIdentity":"`, `"}}`), readLeaderHolder, "error read the response: spec.holderIdentity is longer than 512 bytes"},
		{"a leader Lease with a holder of invalid UTF-8", 200, invalid(size, `{"metadata":{"resourceVersion":"1"},"spec":{"holderIdentity":"`, `"}}`), readLeaderHolder, "error read the response: spec.holderIdentity is longer than 512 bytes"},
		{"a leader Lease with a resourceVersion of escapes", 200, escaped(size, `{"metadata":{"resourceVersion":"`, `"},"spec":{"holderIdentity":"h"}}`), readLeader, "error read the response: metadata.resourceVersion is longer than 64 bytes"},
		{"a leader Lease with a renewTime of invalid UTF-8", 200, invalid(size, `{"metadata":{"resourceVersion":"1"},"spec":{"renewTime":"`, `"}}`), readLeader, "error read the response: spec.renewTime is longer than 64 bytes"},
		{"a leader Lease with an acquireTime of letters", 200, []byte(`{"metadata":{"resourceVersion":"1"},"spec":{"acquireTime":"` + strings.Repeat("a", 64) + `"}}`), readLeader, "error read the response: spec.acquireTime is not a time"},
		{"a leader Lease with a number of digits", 200, zeros(size, `{"metadata":{"resourceVersion":"1"},"spec":{"leaseTransitions":1`, `}}`), readLeader, "error read the response: spec.leaseTransitions is longer than 11 bytes"},
		{"a failed request with a message of escapes", 500, escaped(size, `{"kind":"Status","status":"Failure","reason":"InternalError","code":500,"message":"`, `"}`), readLeaderError, "error of 1024 bytes"},
		{"a failed request with a message of invalid UTF-8", 500, invalid(size, `{"kind":"Status","status":"Failure","reason":"InternalError","code":500,"message":"`, `"}`), readLeaderError, "error of 1023 bytes"},
		{"a failed request with a reason of invalid UTF-8", 500, invalid(size, `{"kind":"Status","status":"Failure","code":500,"message":"m","reason":"`, `"}`), readLeaderError, "error of " + strconv.Itoa(len(tenantclient.NoStatusMessage)) + " bytes"},
		{"a Service named with escapes", 200, escaped(size, `{"items":[{"metadata":{"namespace":"n","name":"`, `"},"spec":{"type":"LoadBalancer"}}]}`), readFirstPage("/api/v1/services", serviceOf), "error read the response: metadata.name is longer than 2048 bytes"},
		{"a Service of a type of invalid UTF-8", 200, invalid(size, `{"items":[{"metadata":{"namespace":"n","name":"s"},"spec":{"type":"`, `"}}]}`), readFirstPage("/api/v1/services", serviceOf), "error <nil>"},
		{"a webhook configuration named with escapes", 200, escaped(size, `{"items":[{"webhooks":[{}],"metadata":{"name":"`, `"}}]}`), readWebhooks("/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations"), "named 0, more false, error read the response: metadata.name is longer than 2048 bytes"},
		{"a webhook with a failure policy of invalid UTF-8", 200, invalid(size, `{"items":[{"metadata":{"name":"c"},"webhooks":[{"failurePolicy":"`, `"}]}]}`), readWebhooks("/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations"), "named 0, more false, error <nil>"},
	}
}

func answering(c amplifier) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(c.body)))
		w.WriteHeader(c.status)
		_, _ = w.Write(c.body)
	})
}

func servingEveryPath(t *testing.T, c amplifier) (*NodesReconciler, *tenant) {
	t.Helper()
	return tenantOf(t, answering(c))
}

func mib(bytes uint64) float64 { return float64(bytes) / (1 << 20) }
