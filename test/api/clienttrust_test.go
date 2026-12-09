// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"fmt"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestTheAPIServersClientTrustReductionTimeOnlyMovesForward(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	const (
		earlier = "2026-12-09T10:00:00Z"
		at      = "2026-12-09T10:00:05Z"
		later   = "2026-12-09T10:00:06Z"
	)
	apiServer := func(reduction string) map[string]any {
		c := map[string]any{"desiredReplicas": int64(1), "readyReplicas": int64(1)}
		if reduction != "" {
			c["clientTrustReductionTime"] = reduction
		}
		return c
	}
	stored := map[string]any{"components": map[string]any{"apiServer": apiServer(at)}}
	without := func(path ...string) map[string]any {
		status := runtime.DeepCopyJSONValue(stored).(map[string]any)
		unstructured.RemoveNestedField(status, path...)
		return status
	}
	with := func(value any, path ...string) map[string]any {
		status := runtime.DeepCopyJSONValue(stored).(map[string]any)
		if err := unstructured.SetNestedField(status, value, path...); err != nil {
			t.Fatal(err)
		}
		return status
	}
	for i, c := range []struct {
		name   string
		status map[string]any
		want   string
	}{
		{"the same", stored, ""},
		{"a later report", with(apiServer(later), "components", "apiServer"), ""},
		{"the components removed", without("components"), "components.apiServer.clientTrustReductionTime cannot be removed once set"},
		{"the API server's removed", without("components", "apiServer"), "components.apiServer.clientTrustReductionTime cannot be removed once set"},
		{"the report removed", with(apiServer(""), "components", "apiServer"), "components.apiServer.clientTrustReductionTime cannot be removed once set"},
		{"the report moved back", with(apiServer(earlier), "components", "apiServer"), "clientTrustReductionTime cannot move back"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			obj := example(t, "controlplane-single.yaml", fmt.Sprintf("client-trust-%d", i))
			if err := k8s.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = k8s.Delete(context.Background(), obj) })
			obj.Object["status"] = runtime.DeepCopyJSONValue(stored)
			if err := k8s.Status().Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
			obj.Object["status"] = c.status
			expect(t, k8s.Status().Update(ctx, obj), c.want)
		})
	}
}
