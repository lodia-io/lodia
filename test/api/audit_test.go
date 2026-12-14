// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/auditpolicy"
)

const (
	notBoth       = "a rule matches non-resource URLs or resources and namespaces, not both"
	badURL        = "must be * or a path that starts with /, with * at most as its last character"
	badGroup      = "must be empty, for the core group, or a lowercase DNS subdomain"
	everyGroup    = "* matches every group only from Kubernetes 1.36, and kube-apiserver 1.35 refuses it: name each group"
	namesNeedKind = "resourceNames needs resources"
	tooMany       = "the rules hold at most 160 entries in all"
)

func withAudit(t *testing.T, audit map[string]any) *unstructured.Unstructured {
	t.Helper()
	obj := example(t, "controlplane-single.yaml", "audit")
	set(t, obj, audit, "spec", "apiServer", "audit")
	return obj
}

func withRules(t *testing.T, rules ...any) *unstructured.Unstructured {
	t.Helper()
	return withAudit(t, map[string]any{"policy": map[string]any{"rules": rules}})
}

func repeated(n int, item func(int) any) []any {
	out := make([]any, 0, n)
	for i := range n {
		out = append(out, item(i))
	}
	return out
}

func TestAnAuditPolicyNeedsItsRulesAndEachItsLevel(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	for _, c := range []struct {
		audit map[string]any
		want  string
	}{
		{map[string]any{}, "spec.apiServer.audit.policy: Required value"},
		{map[string]any{"policy": map[string]any{}}, "spec.apiServer.audit.policy.rules: Required value"},
		{map[string]any{"policy": map[string]any{"rules": []any{map[string]any{"verbs": []any{"get"}}}}}, "spec.apiServer.audit.policy.rules[0].level: Required value"},
	} {
		expect(t, k8s.Create(context.Background(), withAudit(t, c.audit), client.DryRunAll), c.want)
	}
}

func TestAnAuditPolicyHoldsAtMost160EntriesInAll(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	for _, c := range []struct {
		name  string
		rules []any
		want  string
	}{
		{"160 users", repeated(5, func(int) any {
			return map[string]any{"level": "None", "users": repeated(32, func(i int) any { return fmt.Sprint(i) })}
		}), ""},
		{"161 users", append(repeated(5, func(int) any {
			return map[string]any{"level": "None", "users": repeated(32, func(i int) any { return fmt.Sprint(i) })}
		}), map[string]any{"level": "None", "users": []any{"one more"}}), tooMany},
		{"161 of every kind", []any{
			map[string]any{"level": "None", "users": repeated(30, func(int) any { return "u" }), "userGroups": repeated(30, func(int) any { return "g" }), "verbs": repeated(30, func(int) any { return "get" }), "namespaces": repeated(30, func(int) any { return "ns" })},
			map[string]any{"level": "None", "nonResourceURLs": repeated(20, func(int) any { return "/x" })},
			map[string]any{"level": "None", "resources": []any{map[string]any{"group": "", "resources": []any{"pods"}, "resourceNames": []any{"p"}}, map[string]any{"group": "apps"}}},
			map[string]any{"level": "None", "users": repeated(17, func(int) any { return "u" })},
		}, tooMany},
		{"160 of every kind", []any{
			map[string]any{"level": "None", "users": repeated(30, func(int) any { return "u" }), "userGroups": repeated(30, func(int) any { return "g" }), "verbs": repeated(30, func(int) any { return "get" }), "namespaces": repeated(30, func(int) any { return "ns" })},
			map[string]any{"level": "None", "nonResourceURLs": repeated(20, func(int) any { return "/x" })},
			map[string]any{"level": "None", "resources": []any{map[string]any{"group": "", "resources": []any{"pods"}, "resourceNames": []any{"p"}}, map[string]any{"group": "apps"}}},
			map[string]any{"level": "None", "users": repeated(16, func(int) any { return "u" })},
		}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			expect(t, k8s.Create(context.Background(), withRules(t, c.rules...), client.DryRunAll), c.want)
		})
	}
}

func TestAnAuditPolicyAtItsBoundsFitsTheConfigMapWorkloadsWrites(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	widest := strings.Repeat("\u0080", 1024)
	stages := repeated(32, func(int) any { return "ResponseComplete" })
	largest := func() map[string]any {
		rules := repeated(64, func(i int) any {
			users := []any{widest}
			if i < 32 {
				users = append(users, widest)
			}
			return map[string]any{"level": "RequestResponse", "omitStages": stages, "omitManagedFields": false, "users": users, "userGroups": []any{widest}}
		})
		return map[string]any{"omitStages": stages, "omitManagedFields": true, "rules": rules}
	}
	for _, c := range []struct {
		name   string
		policy func() map[string]any
	}{
		{"the largest file the schema admits", largest},
		{"a user of runes outside the BMP", func() map[string]any {
			policy := largest()
			policy["rules"].([]any)[0].(map[string]any)["users"].([]any)[0] = strings.Repeat("😀", 1024)
			return policy
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			obj := withAudit(t, map[string]any{"policy": c.policy()})
			if err := k8s.Create(context.Background(), obj.DeepCopy(), client.DryRunAll); err != nil {
				t.Fatalf("a policy at its bounds is refused: %v", err)
			}
			var cp lodiav1alpha1.ControlPlane
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cp); err != nil {
				t.Fatal(err)
			}
			file, err := auditpolicy.File(cp.Spec.APIServer.Audit.Policy)
			if err != nil {
				t.Fatal(err)
			}
			if len(file) > 1<<20 {
				t.Fatalf("the policy's file is %d bytes, past the 1 MiB a ConfigMap holds", len(file))
			}
			t.Logf("the policy renders %d bytes", len(file))
			written := &corev1.ConfigMap{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
				ObjectMeta: metav1.ObjectMeta{Name: "audit-at-its-bounds", Namespace: "team-a"},
				Data:       map[string]string{"policy.json": string(file)},
			}
			content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(written)
			if err != nil {
				t.Fatal(err)
			}
			if err := k8s.Apply(context.Background(), client.ApplyConfigurationFromUnstructured(&unstructured.Unstructured{Object: content}), client.FieldOwner("lodia.io/test"), client.ForceOwnership); err != nil {
				t.Fatalf("the ConfigMap of a policy at its bounds is refused: %v", err)
			}
			read := &corev1.ConfigMap{}
			if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(written), read); err != nil {
				t.Fatal(err)
			}
			if read.Data["policy.json"] != string(file) {
				t.Error("the ConfigMap reads back other than it was written")
			}
			_ = k8s.Delete(context.Background(), read)
		})
	}
}
