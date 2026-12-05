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

func TestAnAuditPolicyIsRefusedWhereKubeAPIServerRefusesIt(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	group := func(g map[string]any) map[string]any {
		return map[string]any{"level": "Metadata", "resources": []any{g}}
	}
	for _, c := range []struct {
		name  string
		audit map[string]any
		want  string
	}{
		{"the design's example", map[string]any{"policy": map[string]any{
			"omitStages": []any{"RequestReceived"}, "omitManagedFields": true,
			"rules": []any{
				group(map[string]any{"group": "", "resources": []any{"secrets", "configmaps"}}),
				map[string]any{"level": "None", "nonResourceURLs": []any{"/healthz*", "/livez*", "/readyz*"}},
				map[string]any{"level": "Metadata"},
			},
		}}, ""},
		{"no policy", map[string]any{}, "spec.apiServer.audit.policy: Required value"},
		{"no rules", map[string]any{"policy": map[string]any{}}, "spec.apiServer.audit.policy.rules: Required value"},
		{"an empty list of rules", map[string]any{"policy": map[string]any{"rules": []any{}}}, "should have at least 1 items"},
		{"a rule without a level", map[string]any{"policy": map[string]any{"rules": []any{map[string]any{"verbs": []any{"get"}}}}}, "spec.apiServer.audit.policy.rules[0].level: Required value"},
		{"a level kube-apiserver lacks", map[string]any{"policy": map[string]any{"rules": []any{map[string]any{"level": "Debug"}}}}, `rules[0].level: Unsupported value: "Debug"`},
		{"an empty level", map[string]any{"policy": map[string]any{"rules": []any{map[string]any{"level": ""}}}}, `rules[0].level: Unsupported value: ""`},
		{"a policy's stage kube-apiserver lacks", map[string]any{"policy": map[string]any{"omitStages": []any{"Done"}, "rules": []any{map[string]any{"level": "None"}}}}, `policy.omitStages[0]: Unsupported value: "Done"`},
		{"a rule's stage kube-apiserver lacks", map[string]any{"policy": map[string]any{"rules": []any{map[string]any{"level": "None", "omitStages": []any{"Panic", "Done"}}}}}, `rules[0].omitStages[1]: Unsupported value: "Done"`},
		{"every stage", map[string]any{"policy": map[string]any{"omitStages": []any{"RequestReceived", "ResponseStarted", "ResponseComplete", "Panic"}, "rules": []any{map[string]any{"level": "None", "omitStages": []any{"Panic"}, "omitManagedFields": false}}}}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			expect(t, k8s.Create(context.Background(), withAudit(t, c.audit), client.DryRunAll), c.want)
		})
	}
	for _, c := range []struct {
		name string
		rule map[string]any
		want string
	}{
		{"every level", map[string]any{"level": "RequestResponse"}, ""},
		{"the URL *", map[string]any{"level": "None", "nonResourceURLs": []any{"*"}}, ""},
		{"the URL /", map[string]any{"level": "None", "nonResourceURLs": []any{"/"}}, ""},
		{"a URL ending with *", map[string]any{"level": "None", "nonResourceURLs": []any{"/healthz*", "/*"}}, ""},
		{"a URL holding a line break", map[string]any{"level": "None", "nonResourceURLs": []any{"/a\nb"}}, ""},
		{"a URL without its /", map[string]any{"level": "None", "nonResourceURLs": []any{"healthz"}}, badURL},
		{"an empty URL", map[string]any{"level": "None", "nonResourceURLs": []any{""}}, badURL},
		{"a URL with * before its end", map[string]any{"level": "None", "nonResourceURLs": []any{"/a*b"}}, badURL},
		{"two *", map[string]any{"level": "None", "nonResourceURLs": []any{"/a**"}}, badURL},
		{"** alone", map[string]any{"level": "None", "nonResourceURLs": []any{"**"}}, badURL},
		{"URLs and resources", map[string]any{"level": "None", "nonResourceURLs": []any{"/metrics"}, "resources": []any{map[string]any{"group": ""}}}, notBoth},
		{"URLs and namespaces", map[string]any{"level": "None", "nonResourceURLs": []any{"/metrics"}, "namespaces": []any{"default"}}, notBoth},
		{"URLs beside empty lists", map[string]any{"level": "None", "nonResourceURLs": []any{"/metrics"}, "resources": []any{}, "namespaces": []any{}}, ""},
		{"resources and namespaces", map[string]any{"level": "None", "resources": []any{map[string]any{"group": "apps"}}, "namespaces": []any{"", "default"}}, ""},
		{"the core group", group(map[string]any{"group": ""}), ""},
		{"a group", group(map[string]any{"group": "rbac.authorization.k8s.io"}), ""},
		{"a group in capitals", group(map[string]any{"group": "Apps"}), badGroup},
		{"a group with its version", group(map[string]any{"group": "apps/v1"}), badGroup},
		{"a group with an underscore", group(map[string]any{"group": "a_b.example.com"}), badGroup},
		{"a group that starts with a dot", group(map[string]any{"group": ".apps"}), badGroup},
		{"a group that ends with a dash", group(map[string]any{"group": "apps-"}), badGroup},
		{"every group", group(map[string]any{"group": "*"}), everyGroup},
		{"resource names without resources", group(map[string]any{"group": "", "resourceNames": []any{"kube-root-ca.crt"}}), namesNeedKind},
		{"resource names beside an empty list of resources", group(map[string]any{"group": "", "resources": []any{}, "resourceNames": []any{"kube-root-ca.crt"}}), namesNeedKind},
		{"resource names with resources", group(map[string]any{"group": "", "resources": []any{"configmaps"}, "resourceNames": []any{"kube-root-ca.crt"}}), ""},
		{"subresources and wildcards", group(map[string]any{"group": "", "resources": []any{"pods/log", "*", "pods/*", "*/scale"}}), ""},
		{"users, groups and verbs of any text", map[string]any{"level": "Metadata", "users": []any{"", "system:serviceaccount:a:b", "\u0080\u0085\ufffe"}, "userGroups": []any{"oidc:\n"}, "verbs": []any{"get", "Weird"}}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			expect(t, k8s.Create(context.Background(), withRules(t, c.rule), client.DryRunAll), c.want)
		})
	}
}

func TestEveryListAndStringOfAnAuditPolicyIsBounded(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	word := func(n int) string { return strings.Repeat("a", n) }
	group := word(61) + "." + word(63) + "." + word(63) + "." + word(63)
	for _, c := range []struct {
		name   string
		bound  int
		policy func(n int) map[string]any
		field  string
		over   string
	}{
		{"rules", 64, func(n int) map[string]any {
			return map[string]any{"rules": repeated(n, func(int) any { return map[string]any{"level": "None"} })}
		}, "spec.apiServer.audit.policy.rules", "Too many"},
		{"the policy's stages", 32, func(n int) map[string]any {
			return map[string]any{"omitStages": repeated(n, func(int) any { return "Panic" }), "rules": []any{map[string]any{"level": "None"}}}
		}, "spec.apiServer.audit.policy.omitStages", "Too many"},
	} {
		for _, n := range []int{c.bound, c.bound + 1} {
			t.Run(fmt.Sprintf("%s/%d", c.name, n), func(t *testing.T) {
				want := ""
				if n > c.bound {
					want = c.field + ": " + c.over
				}
				expect(t, k8s.Create(context.Background(), withAudit(t, map[string]any{"policy": c.policy(n)}), client.DryRunAll), want)
			})
		}
	}
	for _, c := range []struct {
		name  string
		bound int
		rule  func(n int) map[string]any
		field string
		over  string
	}{
		{"users", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "users": repeated(n, func(int) any { return "u" })}
		}, "rules[0].users", "Too many"},
		{"user groups", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "userGroups": repeated(n, func(int) any { return "g" })}
		}, "rules[0].userGroups", "Too many"},
		{"verbs", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "verbs": repeated(n, func(int) any { return "get" })}
		}, "rules[0].verbs", "Too many"},
		{"groups of resources", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "resources": repeated(n, func(int) any { return map[string]any{"group": ""} })}
		}, "rules[0].resources", "Too many"},
		{"namespaces", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "namespaces": repeated(n, func(int) any { return "ns" })}
		}, "rules[0].namespaces", "Too many"},
		{"non-resource URLs", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "nonResourceURLs": repeated(n, func(int) any { return "/x" })}
		}, "rules[0].nonResourceURLs", "Too many"},
		{"a rule's stages", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "omitStages": repeated(n, func(int) any { return "Panic" })}
		}, "rules[0].omitStages", "Too many"},
		{"resources of a group", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "resources": []any{map[string]any{"resources": repeated(n, func(int) any { return "pods" })}}}
		}, "rules[0].resources[0].resources", "Too many"},
		{"resource names of a group", 32, func(n int) map[string]any {
			return map[string]any{"level": "None", "resources": []any{map[string]any{"resources": []any{"pods"}, "resourceNames": repeated(n, func(int) any { return "p" })}}}
		}, "rules[0].resources[0].resourceNames", "Too many"},
		{"a user", 1024, func(n int) map[string]any { return map[string]any{"level": "None", "users": []any{word(n)}} }, "rules[0].users[0]", "Too long"},
		{"a user group", 1024, func(n int) map[string]any { return map[string]any{"level": "None", "userGroups": []any{word(n)}} }, "rules[0].userGroups[0]", "Too long"},
		{"a verb", 63, func(n int) map[string]any { return map[string]any{"level": "None", "verbs": []any{word(n)}} }, "rules[0].verbs[0]", "Too long"},
		{"a namespace", 253, func(n int) map[string]any { return map[string]any{"level": "None", "namespaces": []any{word(n)}} }, "rules[0].namespaces[0]", "Too long"},
		{"a non-resource URL", 512, func(n int) map[string]any {
			return map[string]any{"level": "None", "nonResourceURLs": []any{"/" + word(n-1)}}
		}, "rules[0].nonResourceURLs[0]", "Too long"},
		{"a group", 253, func(n int) map[string]any {
			return map[string]any{"level": "None", "resources": []any{map[string]any{"group": word(n-253) + group}}}
		}, "rules[0].resources[0].group", "Too long"},
		{"a resource", 253, func(n int) map[string]any {
			return map[string]any{"level": "None", "resources": []any{map[string]any{"resources": []any{word(n)}}}}
		}, "rules[0].resources[0].resources[0]", "Too long"},
		{"a resource name", 253, func(n int) map[string]any {
			return map[string]any{"level": "None", "resources": []any{map[string]any{"resources": []any{"pods"}, "resourceNames": []any{word(n)}}}}
		}, "rules[0].resources[0].resourceNames[0]", "Too long"},
	} {
		for _, n := range []int{c.bound, c.bound + 1} {
			t.Run(fmt.Sprintf("%s/%d", c.name, n), func(t *testing.T) {
				want := ""
				if n > c.bound {
					want = "spec.apiServer.audit.policy." + c.field + ": " + c.over
				}
				expect(t, k8s.Create(context.Background(), withRules(t, c.rule(n)), client.DryRunAll), want)
			})
		}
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
