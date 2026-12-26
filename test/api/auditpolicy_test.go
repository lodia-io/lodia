// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/mod/modfile"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/auditpolicy"
	"go.lodia.io/lodia/internal/versions"
)

type loaded struct {
	Error  string         `json:"error"`
	Policy map[string]any `json:"policy"`
}

var programsDir string

var loaders = map[string]struct {
	requires []string
	paths    int
	programs func() (map[string]string, error)
}{
	"auditpolicy":     {[]string{"k8s.io/apiserver"}, 13, programs("auditpolicy")},
	"admissionconfig": {[]string{"k8s.io/apimachinery", "k8s.io/apiserver", "k8s.io/kubernetes", "k8s.io/pod-security-admission"}, 13, programs("admissionconfig")},
}

func programs(loader string) func() (map[string]string, error) {
	return sync.OnceValues(func() (map[string]string, error) {
		out := map[string]string{}
		for _, minor := range versions.Minors() {
			program := filepath.Join(programsDir, loader+"-"+minor)
			build := exec.Command("go", "build", "-o", program, ".")
			build.Dir = filepath.Join("..", loader, minor)
			if output, err := build.CombinedOutput(); err != nil {
				return nil, &buildError{loader: loader, minor: minor, output: string(output), err: err}
			}
			out[minor] = program
		}
		return out, nil
	})
}

type buildError struct {
	loader, minor, output string
	err                   error
}

func (e *buildError) Error() string {
	return "build the program of test/" + e.loader + "/" + e.minor + ": " + e.err.Error() + "\n" + e.output
}

func built(t *testing.T, loader string) map[string]string {
	t.Helper()
	out, err := loaders[loader].programs()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func run(t *testing.T, program string, stdin []byte, args ...string) []byte {
	t.Helper()
	cmd := exec.Command(program, args...)
	cmd.Stdin = bytes.NewReader(stdin)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", program, args, err, stderr.String())
	}
	return out
}

func TestTheLoadersModulesAreTheMinorsLodiaRunsEachOnItsOwnKubernetes(t *testing.T) {
	ofUpstream := regexp.MustCompile(`^k8s\.io/\S+ v[01]\.([1-9][0-9]*)\.`)
	for loader, l := range loaders {
		entries, err := os.ReadDir(filepath.Join("..", loader))
		if err != nil {
			t.Fatal(err)
		}
		var found []string
		for _, e := range entries {
			if e.IsDir() {
				found = append(found, e.Name())
			}
		}
		if !slices.Equal(found, versions.Minors()) {
			t.Fatalf("test/%s holds the modules %v, want one for each minor Lodia runs, %v", loader, found, versions.Minors())
		}
		var first []byte
		for _, minor := range found {
			dir := filepath.Join("..", loader, minor)
			raw, err := os.ReadFile(filepath.Join(dir, "go.mod"))
			if err != nil {
				t.Fatal(err)
			}
			file, err := modfile.Parse("go.mod", raw, nil)
			if err != nil {
				t.Fatal(err)
			}
			if want := "go.lodia.io/lodia/test/" + loader + "/" + minor; file.Module.Mod.Path != want {
				t.Errorf("%s is the module %s, want %s", dir, file.Module.Mod.Path, want)
			}
			var direct []string
			for _, r := range file.Require {
				if !r.Indirect {
					direct = append(direct, r.Mod.Path)
				}
			}
			if !slices.Equal(direct, l.requires) || len(file.Replace) > 0 {
				t.Errorf("%s requires %v and replaces %d modules, want %v and none", dir, direct, len(file.Replace), l.requires)
			}
			list := exec.Command("go", "list", "-deps", "-f", "{{with .Module}}{{.Path}} {{.Version}}{{end}}", ".")
			list.Dir = dir
			listed, err := list.Output()
			if err != nil {
				t.Fatalf("go list in %s: %v", dir, err)
			}
			_, number, _ := strings.Cut(minor, ".")
			for _, line := range slices.Compact(slices.Sorted(strings.Lines(string(listed)))) {
				if version := ofUpstream.FindStringSubmatch(line); len(version) == 2 && version[1] != number {
					t.Errorf("%s builds with %s, want %s's", dir, strings.TrimSpace(line), minor)
				}
			}
			program, err := os.ReadFile(filepath.Join(dir, "main.go"))
			if err != nil {
				t.Fatal(err)
			}
			if first == nil {
				first = program
			} else if !bytes.Equal(program, first) {
				t.Errorf("%s/main.go differs from that of %s", dir, found[0])
			}
		}
	}
}

func paths(t reflect.Type, prefix string, out map[string]string) {
	pointer := ""
	for t.Kind() == reflect.Pointer {
		t, pointer = t.Elem(), "*"
	}
	switch t.Kind() {
	case reflect.Struct:
		for f := range t.Fields() {
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "" || name == "-" {
				continue
			}
			paths(f.Type, prefix+pointer+"."+name, out)
		}
	case reflect.Slice:
		paths(t.Elem(), prefix+pointer+"[]", out)
	default:
		out[prefix] = pointer + t.Kind().String()
	}
}

func common(byMinor map[string]map[string]string) map[string]string {
	var out map[string]string
	for _, minor := range slices.Sorted(maps.Keys(byMinor)) {
		if out == nil {
			out = maps.Clone(byMinor[minor])
			continue
		}
		maps.DeleteFunc(out, func(path, kind string) bool { return byMinor[minor][path] != kind })
	}
	maps.DeleteFunc(out, func(path, _ string) bool { return strings.HasPrefix(path, ".metadata.") })
	return out
}

func TestThePathsEveryMinorHasAreThoseTheirKindsAgreeOnLessMetadata(t *testing.T) {
	got := common(map[string]map[string]string{
		"1.35": {".a": "string", ".b": "*bool", ".c": "string", ".metadata.name": "string"},
		"1.36": {".a": "string", ".b": "bool", ".c": "string", ".d": "string", ".metadata.name": "string"},
		"1.37": {".a": "string", ".c": "string", ".d": "string", ".metadata.name": "string"},
	})
	if want := map[string]string{".a": "string", ".c": "string"}; !maps.Equal(got, want) {
		t.Errorf("the paths every minor has are %v, want %v", got, want)
	}
}

func expectThePathsEveryMinorHas(t *testing.T, loader string, ours map[string]string) {
	t.Helper()
	byMinor := map[string]map[string]string{}
	for minor, program := range built(t, loader) {
		var printed map[string]string
		if err := json.Unmarshal(run(t, program, nil, "paths"), &printed); err != nil {
			t.Fatal(err)
		}
		byMinor[minor] = printed
	}
	if got := slices.Sorted(maps.Keys(byMinor)); !slices.Equal(got, versions.Minors()) {
		t.Fatalf("the paths come from %v, want %v", got, versions.Minors())
	}
	theirs := common(byMinor)
	if count := loaders[loader].paths; len(theirs) != count {
		t.Errorf("the minors share %d paths, the copy was written for %d: %v", len(theirs), count, theirs)
	}
	if !maps.Equal(ours, theirs) {
		for p, kind := range theirs {
			if ours[p] != kind {
				t.Errorf("every minor has %s of %s, Lodia's %q", p, kind, ours[p])
			}
		}
		for p, kind := range ours {
			if _, ok := theirs[p]; !ok {
				t.Errorf("Lodia's alone has %s of %s", p, kind)
			}
		}
	}
}

func TestLodiasAuditPolicyHasThePathsEveryMinorHas(t *testing.T) {
	ours := map[string]string{}
	paths(reflect.TypeFor[lodiav1alpha1.AuditPolicy](), "", ours)
	expectThePathsEveryMinorHas(t, "auditpolicy", ours)
}

type auditCase struct {
	name   string
	policy map[string]any
}

func auditCases() []auditCase {
	base := func(rule map[string]any) map[string]any {
		return map[string]any{"rules": []any{rule, map[string]any{"level": "Metadata"}}}
	}
	group := func(g map[string]any) map[string]any {
		return base(map[string]any{"level": "Request", "resources": []any{g}})
	}
	runes := []string{"", "*", "\u007f", "\u0080", "\u0085", "\u009f", "\ufffe", "\uffff", "\u2028", "\ufeff", "😀", "a\nb", "a b", "<&>"}
	var out []auditCase
	for _, level := range []string{"None", "Metadata", "Request", "RequestResponse", "", "Debug", "metadata", " None"} {
		out = append(out, auditCase{"level " + level, base(map[string]any{"level": level})})
	}
	for _, stage := range []string{"RequestReceived", "ResponseStarted", "ResponseComplete", "Panic", "", "Done", "panic"} {
		out = append(out,
			auditCase{"policy stage " + stage, map[string]any{"omitStages": []any{stage}, "rules": []any{map[string]any{"level": "None"}}}},
			auditCase{"rule stage " + stage, base(map[string]any{"level": "None", "omitStages": []any{"Panic", stage}})})
	}
	urls := append([]string{"/", "/*", "/a*", "/healthz*", "a", "**", "/a*b", "/**", "*/", "/*a", "/\u0080", "/\u0085*", "/\ufffe", "/a\nb", "/😀", strings.Repeat("/", 512)}, runes...)
	for _, url := range urls {
		out = append(out, auditCase{"URL " + url, base(map[string]any{"level": "None", "nonResourceURLs": []any{url}})})
	}
	out = append(out,
		auditCase{"URLs and resources", base(map[string]any{"level": "None", "nonResourceURLs": []any{"/metrics"}, "resources": []any{map[string]any{"group": ""}}})},
		auditCase{"URLs and namespaces", base(map[string]any{"level": "None", "nonResourceURLs": []any{"/metrics"}, "namespaces": []any{""}})},
		auditCase{"URLs beside empty lists", base(map[string]any{"level": "None", "nonResourceURLs": []any{"/metrics"}, "resources": []any{}, "namespaces": []any{}})},
		auditCase{"no rules", map[string]any{"rules": []any{}}},
		auditCase{"omitManagedFields everywhere", map[string]any{"omitManagedFields": true, "rules": []any{map[string]any{"level": "Request", "omitManagedFields": false}, map[string]any{"level": "Request", "omitManagedFields": true}}}},
	)
	for _, g := range append([]string{"apps", "rbac.authorization.k8s.io", "a.b-c.d", "Apps", "a_b", ".a", "a.", "-a", "a-", "a..b", "a*", "apps/v1", strings.Repeat("a", 64), strings.Repeat("a", 61) + "." + strings.Repeat("a", 63) + "." + strings.Repeat("a", 63) + "." + strings.Repeat("a", 63)}, runes...) {
		out = append(out, auditCase{"group " + g, group(map[string]any{"group": g, "resources": []any{"pods"}})})
	}
	out = append(out,
		auditCase{"resource names without resources", group(map[string]any{"group": "", "resourceNames": []any{"a"}})},
		auditCase{"resource names beside an empty list", group(map[string]any{"group": "", "resources": []any{}, "resourceNames": []any{"a"}})},
		auditCase{"resource names with resources", group(map[string]any{"group": "", "resources": []any{"pods"}, "resourceNames": []any{"a"}})},
		auditCase{"a group with nothing", group(map[string]any{})},
	)
	for _, field := range []string{"users", "userGroups", "verbs", "namespaces"} {
		for _, value := range runes {
			out = append(out, auditCase{field + " " + value, base(map[string]any{"level": "Metadata", field: []any{value}})})
		}
	}
	for _, field := range []string{"resources", "resourceNames"} {
		for _, value := range append([]string{"pods/log", "*/scale", "pods/*"}, runes...) {
			out = append(out, auditCase{"group's " + field + " " + value, group(map[string]any{"group": "", "resources": []any{"pods"}, field: []any{value}})})
		}
	}
	return out
}

func TestEveryMinorLoadsWhatTheSchemaAdmitsAsTheSameRulesAndRefusesTheRest(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	cases := auditCases()
	admitted := make([]bool, len(cases))
	rendered := make([][]byte, len(cases))
	files := make([]string, len(cases))
	for i, c := range cases {
		obj := example(t, "controlplane-single.yaml", "differential")
		set(t, obj, map[string]any{"policy": c.policy}, "spec", "apiServer", "audit")
		sent := obj.DeepCopy()
		admitted[i] = k8s.Create(context.Background(), obj, client.DryRunAll) == nil
		if !admitted[i] {
			obj = sent
		}
		var cp lodiav1alpha1.ControlPlane
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cp); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		file, err := auditpolicy.File(cp.Spec.APIServer.Audit.Policy)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		rendered[i], files[i] = file, string(file)
	}
	verdicts := verdictsOf[loaded](t, "auditpolicy", files)
	refusedOnPurpose := 0
	for i, c := range cases {
		for _, minor := range versions.Minors() {
			v := verdicts[minor][i]
			loads := v.Error == ""
			if !admitted[i] && loads && namesEveryGroup(c.policy) && minor != "1.35" {
				refusedOnPurpose++
				continue
			}
			if admitted[i] != loads {
				t.Errorf("%s: the schema admits it %t, kube-apiserver %s loads it %t (%s)\n%s", c.name, admitted[i], minor, loads, v.Error, rendered[i])
				continue
			}
			if loads && !sameRules(t, rendered[i], v.Policy) {
				t.Errorf("%s: kube-apiserver %s loads\n%v\nfrom\n%s", c.name, minor, v.Policy, rendered[i])
			}
		}
	}
	if want := len(versions.Minors()) - 1; refusedOnPurpose != want {
		t.Errorf("the schema refuses the group * where %d minors load it, want %d", refusedOnPurpose, want)
	}
	t.Logf("%d policies through the schema and kube-apiserver %v", len(cases), versions.Minors())
}

func verdictsOf[V any](t *testing.T, loader string, files []string) map[string][]V {
	t.Helper()
	stdin, err := json.Marshal(files)
	if err != nil {
		t.Fatal(err)
	}
	verdicts := map[string][]V{}
	for minor, program := range built(t, loader) {
		var out []V
		if err := json.Unmarshal(run(t, program, stdin), &out); err != nil {
			t.Fatal(err)
		}
		if len(out) != len(files) {
			t.Fatalf("kube-apiserver %s gave %d verdicts for %d files", minor, len(out), len(files))
		}
		verdicts[minor] = out
	}
	if got := slices.Sorted(maps.Keys(verdicts)); !slices.Equal(got, versions.Minors()) {
		t.Fatalf("verdicts come from %v, want every minor Lodia runs, %v", got, versions.Minors())
	}
	return verdicts
}

func namesEveryGroup(policy map[string]any) bool {
	for _, rule := range policy["rules"].([]any) {
		resources, _ := rule.(map[string]any)["resources"].([]any)
		for _, g := range resources {
			if g.(map[string]any)["group"] == "*" {
				return true
			}
		}
	}
	return false
}

func sameRules(t *testing.T, file []byte, policy map[string]any) bool {
	t.Helper()
	var ours map[string]any
	if err := json.Unmarshal(file, &ours); err != nil {
		t.Fatal(err)
	}
	for _, m := range []map[string]any{ours, policy} {
		delete(m, "apiVersion")
		delete(m, "kind")
		delete(m, "metadata")
	}
	return reflect.DeepEqual(ours, policy)
}
