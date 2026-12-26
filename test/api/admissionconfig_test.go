// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/admissionconfig"
	"go.lodia.io/lodia/internal/versions"
)

func TestLodiasAdmissionHasThePathsEveryMinorHas(t *testing.T) {
	typed := map[string]string{}
	paths(reflect.TypeFor[lodiav1alpha1.Admission](), "", typed)
	ours := map[string]string{}
	for path, kind := range typed {
		path = strings.Replace(path, ".defaults*.", ".defaults.", 1)
		if version, ok := strings.CutSuffix(path, "Version"); ok {
			path = version + "-version"
		}
		ours[path] = kind
	}
	expectThePathsEveryMinorHas(t, "admissionconfig", ours)
}

type admissionCase struct {
	name      string
	admission map[string]any
	lodias    bool
}

func admissionCases() []admissionCase {
	limits := func(limits ...any) map[string]any {
		return map[string]any{"eventRateLimit": map[string]any{"limits": append([]any{}, limits...)}}
	}
	limit := func(kind string, change map[string]any) map[string]any {
		out := map[string]any{"type": kind, "qps": int64(5), "burst": int64(10)}
		maps.Copy(out, change)
		return out
	}
	podSecurity := func(value map[string]any) map[string]any { return map[string]any{"podSecurity": value} }
	defaults := func(field string, value any) map[string]any {
		return podSecurity(map[string]any{"defaults": map[string]any{field: value}})
	}
	exempt := func(field string, names ...any) map[string]any {
		return podSecurity(map[string]any{"exemptions": map[string]any{field: append([]any{}, names...)}})
	}
	numbered := func(n int) []any {
		var out []any
		for i := range n {
			out = append(out, fmt.Sprintf("n%d", i))
		}
		return out
	}
	out := []admissionCase{
		{"nothing", map[string]any{}, true},
		{"no limits", limits(), false},
		{"every type of limit", limits(limit("User", nil), limit("Server", nil), limit("SourceAndObject", nil), limit("Namespace", nil)), false},
		{"a type twice", limits(limit("User", nil), limit("User", map[string]any{"qps": int64(6)})), true},
		{"no PodSecurity", podSecurity(map[string]any{}), true},
		{"empty defaults", podSecurity(map[string]any{"defaults": map[string]any{}}), false},
		{"empty exemptions", podSecurity(map[string]any{"exemptions": map[string]any{}}), true},
		{"both plugins", map[string]any{
			"eventRateLimit": map[string]any{"limits": []any{limit("Namespace", map[string]any{"cacheSize": int64(2000)})}},
			"podSecurity": map[string]any{
				"defaults":   map[string]any{"enforce": "baseline", "enforceVersion": "v1.38", "audit": "restricted", "auditVersion": "v1.37", "warn": "restricted", "warnVersion": "latest"},
				"exemptions": map[string]any{"usernames": []any{"ci"}, "namespaces": []any{"kube-flannel"}, "runtimeClasses": []any{"kata"}},
			},
		}, false},
	}
	for _, kind := range []string{"Server", "Namespace", "User", "SourceAndObject", "", "server", "Source", " User"} {
		out = append(out, admissionCase{fmt.Sprintf("a limit of type %q", kind), limits(limit(kind, nil)), false})
	}
	for _, field := range []string{"qps", "burst"} {
		for _, n := range []int64{-1, 0, 1, 1<<31 - 1} {
			out = append(out, admissionCase{fmt.Sprintf("%s %d", field, n), limits(limit("Namespace", map[string]any{field: n})), false})
		}
	}
	for n, lodias := range map[int64]bool{-1: false, 0: true, 1: false, 65536: false, 65537: true} {
		out = append(out, admissionCase{fmt.Sprintf("cacheSize %d", n), limits(limit("User", map[string]any{"cacheSize": n})), lodias})
	}
	for _, n := range []int64{-1, 1} {
		out = append(out, admissionCase{fmt.Sprintf("cacheSize %d on Server", n), limits(limit("Server", map[string]any{"cacheSize": n})), true})
	}
	for _, field := range []string{"enforce", "audit", "warn"} {
		for value, lodias := range map[string]bool{"privileged": false, "baseline": false, "restricted": false, "": true, "Baseline": false, "none": false} {
			out = append(out, admissionCase{fmt.Sprintf("%s %q", field, value), defaults(field, value), lodias})
		}
		for value, lodias := range map[string]bool{
			"latest": false, "v1.0": false, "v1.25": false, "v1.38": false, "v1.999": false, "v1.1000": true, "": true,
			"1.38": false, "v1": false, "v1.": false, "v1.38.0": false, "v2.0": false, "v1.01": false, "Latest": false, "v1.38\n": false, "v1x38": false, "latestv1.38": false,
		} {
			out = append(out, admissionCase{fmt.Sprintf("%sVersion %q", field, value), defaults(field+"Version", value), lodias})
		}
		out = append(out,
			admissionCase{field + " with a space after it", defaults(field, "baseline "), false},
			admissionCase{field + "Version with a space before it", defaults(field+"Version", " v1.38"), false})
	}
	runes := []string{"\u007f", "\u0085", "\u009f", "\ufffe", "\uffff", "\u2028", "\ufeff", "😀", "a\nb", "a b", "<&>", "*", `"a"`, "a,b"}
	for _, name := range append([]string{"system:serviceaccount:kube-system:job-controller", "Alice@example.com", " ", strings.Repeat("ü", 1024)}, runes...) {
		out = append(out, admissionCase{fmt.Sprintf("the user %.40q", name), exempt("usernames", name), false})
	}
	for _, name := range append([]string{"a", "1", "a-b", "kube-system", strings.Repeat("a", 63), strings.Repeat("a", 64), "", "A", "a.b", "a_b", "-a", "a-", "kube-system\n"}, runes...) {
		out = append(out, admissionCase{fmt.Sprintf("the namespace %.40q", name), exempt("namespaces", name), false})
	}
	label := strings.Repeat("a", 63)
	for _, name := range append([]string{
		"kata", "1", "a.b-c", strings.Repeat("a", 64), strings.Join([]string{label, label, label, label[:61]}, "."), strings.Join([]string{label, label, label, label[:62]}, "."),
		"", "Kata", "a_b", "-a", "a.", ".a", "a..b", "a/b",
	}, runes...) {
		out = append(out, admissionCase{fmt.Sprintf("the RuntimeClass %.40q", name), exempt("runtimeClasses", name), false})
	}
	out = append(out, admissionCase{"an empty user", exempt("usernames", ""), false}, admissionCase{"a user of 1025 characters", exempt("usernames", strings.Repeat("a", 1025)), true})
	for _, field := range []string{"usernames", "namespaces", "runtimeClasses"} {
		out = append(out,
			admissionCase{"no " + field, exempt(field), false},
			admissionCase{"two " + field, exempt(field, "b", "a"), false},
			admissionCase{"one of the " + field + " twice", exempt(field, "a", "b", "a"), false},
			admissionCase{"32 " + field, exempt(field, numbered(32)...), false},
			admissionCase{"33 " + field, exempt(field, numbered(33)...), true})
	}
	return out
}

func TestEveryMinorLoadsTheAdmissionTheSchemaAdmitsAsItStandsAndRefusesTheRestBesideLodiasOwnRefusals(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	cases := admissionCases()
	admitted, files := make([]bool, len(cases)), make([]string, len(cases))
	for i, c := range cases {
		obj := example(t, "controlplane-single.yaml", "admission")
		if err := unstructured.SetNestedField(obj.Object, c.admission, "spec", "apiServer", "admission"); err != nil {
			t.Fatal(err)
		}
		sent := obj.DeepCopy()
		admitted[i] = k8s.Create(context.Background(), obj, client.DryRunAll) == nil
		if !admitted[i] {
			obj = sent
		}
		var cp lodiav1alpha1.ControlPlane
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cp); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		file, err := admissionconfig.File(cp.Spec.APIServer.Admission)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		files[i] = string(file)
	}
	verdicts := verdictsOf[admissionVerdict](t, "admissionconfig", files)
	for i, c := range cases {
		for _, minor := range versions.Minors() {
			v := verdicts[minor][i]
			switch loads := v.Error == ""; {
			case c.lodias && (admitted[i] || !loads):
				t.Errorf("%s: a refusal of Lodia's own, but the schema admits it %t, and kube-apiserver %s loads it %t (%s)\n%s", c.name, admitted[i], minor, loads, v.Error, files[i])
			case !c.lodias && admitted[i] != loads:
				t.Errorf("%s: the schema admits it %t, kube-apiserver %s loads it %t (%s)\n%s", c.name, admitted[i], minor, loads, v.Error, files[i])
			case loads && !holdsTheFile(t, v.Loaded, files[i]):
				t.Errorf("%s: kube-apiserver %s loads\n%v\nfrom\n%s", c.name, minor, v.Loaded, files[i])
			}
		}
	}
	t.Logf("%d configurations through the schema and kube-apiserver %v", len(cases), versions.Minors())
}

type admissionVerdict struct {
	Error  string         `json:"error"`
	Loaded map[string]any `json:"loaded"`
}

func holdsTheFile(t *testing.T, loaded map[string]any, file string) bool {
	t.Helper()
	var ours struct {
		Plugins []struct {
			Name          string         `json:"name"`
			Configuration map[string]any `json:"configuration"`
		} `json:"plugins"`
	}
	if err := json.Unmarshal([]byte(file), &ours); err != nil {
		t.Fatal(err)
	}
	for _, plugin := range ours.Plugins {
		delete(plugin.Configuration, "apiVersion")
		delete(plugin.Configuration, "kind")
		if !holds(loaded[plugin.Name], plugin.Configuration) {
			return false
		}
	}
	return len(loaded) == len(ours.Plugins)
}

func holds(loaded, written any) bool {
	fields, ok := written.(map[string]any)
	if !ok {
		return reflect.DeepEqual(loaded, written)
	}
	in, _ := loaded.(map[string]any)
	for name, value := range fields {
		if !holds(in[name], value) {
			return false
		}
	}
	return true
}
