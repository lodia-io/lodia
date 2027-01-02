// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

type constant struct {
	name, value string
}

func constants(t *testing.T, file string) []constant {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), filepath.Join("..", "..", "api", "v1alpha1", file), nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var out []constant
	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			v := spec.(*ast.ValueSpec)
			lit, ok := v.Values[0].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				t.Fatalf("%s in %s is not a string literal", v.Names[0].Name, file)
			}
			value, err := strconv.Unquote(lit.Value)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, constant{v.Names[0].Name, value})
		}
	}
	return out
}

func reference(t *testing.T, page string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "docs", "reference", page))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func crdSchema(t *testing.T, manifest []byte) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	crd := &apiextensionsv1.CustomResourceDefinition{}
	if err := yaml.Unmarshal(manifest, crd); err != nil {
		t.Fatal(err)
	}
	return *crd.Spec.Versions[0].Schema.OpenAPIV3Schema
}

func at(t *testing.T, schema apiextensionsv1.JSONSchemaProps, path string) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	for name := range strings.SplitSeq(path, ".") {
		if name == "" {
			continue
		}
		child, ok := schema.Properties[name]
		if !ok {
			t.Fatalf("the schema has no %s", path)
		}
		schema = child
	}
	return schema
}

func rules(schema apiextensionsv1.JSONSchemaProps) []string {
	out := make([]string, 0, len(schema.XValidations))
	for _, r := range schema.XValidations {
		out = append(out, r.Rule)
	}
	return out
}

func TestEveryReasonIsNamedByItsValueAndDocumented(t *testing.T) {
	documented := map[string]bool{}
	for line := range strings.Lines(reference(t, "conditions.md")) {
		if cells := strings.Split(line, "|"); len(cells) > 1 {
			for reason := range strings.SplitSeq(cells[1], ",") {
				documented[strings.Trim(reason, " `")] = true
			}
		}
	}
	for _, c := range constants(t, "conditions.go") {
		reason, ok := strings.CutPrefix(c.name, "Reason")
		if !ok {
			continue
		}
		if c.value != reason {
			t.Errorf("%s is %q", c.name, c.value)
		}
		if !documented[c.value] {
			t.Errorf("no table of docs/reference/conditions.md has a row for the reason %s", c.value)
		}
	}
}

func TestEveryConditionIsDocumented(t *testing.T) {
	page := reference(t, "conditions.md")
	for _, c := range constants(t, "conditions.go") {
		if strings.HasPrefix(c.name, "Condition") && !strings.Contains(page, "`"+c.value+"`") {
			t.Errorf("docs/reference/conditions.md does not name the condition %s", c.value)
		}
	}
}

func TestEveryLabelIsDocumented(t *testing.T) {
	page := reference(t, "names.md")
	keys := map[string]string{}
	all := constants(t, "labels.go")
	for _, c := range all {
		keys[c.name] = c.value
	}
	for _, c := range all {
		want := []string{"`" + c.value + "`", "`" + c.value + ": "}
		if key, ok := keys[c.name+"Label"]; ok {
			want = []string{"`" + key + ": " + c.value + "`"}
		}
		if !slices.ContainsFunc(want, func(s string) bool { return strings.Contains(page, s) }) {
			t.Errorf("docs/reference/names.md has no %s for %s", want[0], c.name)
		}
	}
}

func TestTheNamesOfTheTenantsContainersArePromised(t *testing.T) {
	page := reference(t, "names.md")
	for _, c := range []struct{ name, value string }{
		{"APIServerComponent", lodiav1alpha1.APIServerComponent},
		{"ControllerManagerComponent", lodiav1alpha1.ControllerManagerComponent},
		{"SchedulerComponent", lodiav1alpha1.SchedulerComponent},
		{"EtcdComponent", lodiav1alpha1.EtcdComponent},
		{"RehearsalComponent", lodiav1alpha1.RehearsalComponent},
	} {
		if row := "| `" + c.value + "` | `" + c.name + "` |"; !strings.Contains(page, row) {
			t.Errorf("docs/reference/names.md has no row %q", row)
		}
	}
	_, promise, ok := strings.Cut(page, "A log collector may rely on the names of these containers:")
	if !ok {
		t.Fatal("docs/reference/names.md has no sentence that promises the names of the tenant's containers")
	}
	promise, _, _ = strings.Cut(promise, "\n")
	for _, name := range []string{lodiav1alpha1.APIServerComponent, lodiav1alpha1.ControllerManagerComponent, lodiav1alpha1.SchedulerComponent, lodiav1alpha1.AuditContainer} {
		if !strings.Contains(promise, "`"+name+"`") {
			t.Errorf("the sentence of docs/reference/names.md that promises the tenant's containers has no `%s`", name)
		}
	}
}

func TestTheDefaultQuotaIsOneValue(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "api", "crds", "lodia.io_datastoreclasses.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	class := crdSchema(t, raw)
	quota := at(t, class, "spec.etcd.quotaBackendBytes")
	if quota.Default == nil || string(quota.Default.Raw) != strconv.Quote(lodiav1alpha1.DefaultQuotaBackendBytes) {
		t.Errorf("spec.etcd.quotaBackendBytes defaults to %v, want %q", quota.Default, lodiav1alpha1.DefaultQuotaBackendBytes)
	}
	literal := regexp.MustCompile(`: '([^']*)'\]`)
	var found int
	for _, rule := range at(t, class, "spec").XValidations {
		for _, m := range literal.FindAllStringSubmatch(rule.Rule, -1) {
			found++
			if m[1] != lodiav1alpha1.DefaultQuotaBackendBytes {
				t.Errorf("the rule on spec names the quota %s, want %s: %s", m[1], lodiav1alpha1.DefaultQuotaBackendBytes, rule.Rule)
			}
		}
		if literal.MatchString(rule.Rule) && !strings.Contains(rule.Message, "or "+lodiav1alpha1.DefaultQuotaBackendBytes+",") {
			t.Errorf("the message of the rule on spec does not name the default quota %s: %s", lodiav1alpha1.DefaultQuotaBackendBytes, rule.Message)
		}
	}
	if found == 0 {
		t.Errorf("no rule on spec names the default quota %s", lodiav1alpha1.DefaultQuotaBackendBytes)
	}
}
