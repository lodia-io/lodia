// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"strings"
	"testing"

	"go.lodia.io/lodia/internal/tenantclient"
)

func TestAnObjectStandsWhereAnApplyOfItsRenderWouldChangeNothing(t *testing.T) {
	t.Parallel()
	rendered := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"namespace": "kube-system", "name": "web", "labels": map[string]any{"app": "web"}},
		"spec": map[string]any{
			"paused":   true,
			"replicas": int64(2),
			"selector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
			"template": map[string]any{"spec": map[string]any{
				"containers": []any{map[string]any{
					"name":  "web",
					"args":  []any{`--say="hello"`, "--loud"},
					"env":   []any{map[string]any{"name": "MOOD", "value": "calm"}, map[string]any{"name": "TONE", "value": "low"}},
					"ports": []any{map[string]any{"containerPort": int64(53)}},
				}},
				"volumes": []any{map[string]any{"name": "run", "emptyDir": map[string]any{}}},
			}},
		},
	}
	const (
		port   = `"k:{\"containerPort\":53,\"protocol\":\"TCP\"}":{".":{},"f:containerPort":{}}`
		mood   = `"k:{\"name\":\"MOOD\"}":{".":{},"f:name":{},"f:value":{}}`
		tone   = `"k:{\"name\":\"TONE\"}":{".":{},"f:name":{},"f:value":{}}`
		env    = `{"name":"MOOD","value":"calm"},{"name":"TONE","value":"low"}`
		fields = `"fieldsV1":{"f:metadata":{"f:labels":{"f:app":{}}},"f:spec":{"f:paused":{},"f:replicas":{},"f:selector":{},"f:template":{"f:spec":{"f:containers":{"k:{\"name\":\"web\"}":{".":{},"f:name":{},"f:args":{},"f:env":{` + mood + `,` + tone + `},"f:ports":{` + port + `}}},"f:volumes":{"k:{\"name\":\"run\"}":{".":{},"f:name":{},"f:emptyDir":{}}}}}}}`
		lodias = `{"manager":"` + FieldManager + `","operation":"Apply",` + fields + `}`
		found  = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"namespace":"kube-system","name":"web","uid":"7a3c","resourceVersion":"42","generation":1,"labels":{"app":"web","theirs":"x"},` +
			`"managedFields":[` + lodias + `,{"manager":"kubectl","operation":"Update","fieldsV1":{"f:metadata":{"f:labels":{"f:theirs":{}}}}}]},` +
			`"spec":{"paused":true,"replicas":2,"selector":{"matchLabels":{"app":"web"}},"strategy":{"type":"RollingUpdate"},` +
			`"template":{"spec":{"containers":[{"name":"web","args":["--say=\"hello\"","--loud"],"env":[` + env + `],"ports":[{"containerPort":53,"protocol":"TCP"}],"imagePullPolicy":"Always"}],"volumes":[{"name":"run","emptyDir":{}}]}}},"status":{"replicas":1}}`
	)
	padded := `{"manager":"` + FieldManager + `","operation":"Apply","fieldsV1":{` + strings.Repeat(" ", maxFieldsRaw*3/4) + `}},`
	for _, c := range []struct {
		name, old, changed string
		stands             bool
	}{
		{"beside defaults and another's label", "", "", true},
		{"beside another's variables", env, `{"name":"FIRST","value":"x"},{"name":"MOOD","value":"calm"},{"name":"NEXT","value":"y"},{"name":"TONE","value":"low"},{"name":"LAST","value":"z"}`, true},
		{"beside another's port under the number of Lodia's", `"protocol":"TCP"}`, `"protocol":"TCP"},{"containerPort":53,"protocol":"UDP"}`, true},
		{"beside another's field in an empty map", `"emptyDir":{}`, `"emptyDir":{"sizeLimit":"1Mi"}`, true},
		{"with a string escaped otherwise", `"--loud"`, `"\u002d-loud"`, true},
		{"with another value", `"replicas":2`, `"replicas":3`, false},
		{"without a value", `"paused":true,"replicas"`, `"replicas"`, false},
		{"with a number as a string", `[{"containerPort":53,`, `[{"containerPort":"53",`, false},
		{"with a boolean as a string", `"paused":true`, `"paused":"true"`, false},
		{"with a longer list", `"--loud"]`, `"--loud","--long"]`, false},
		{"with a shorter list", `,"--loud"]`, `]`, false},
		{"with a string for a list", `["--say=\"hello\"","--loud"]`, `"--loud"`, false},
		{"with a list in another order", `"--say=\"hello\"","--loud"`, `"--loud","--say=\"hello\""`, false},
		{"with its variables in another order", env, `{"name":"TONE","value":"low"},{"name":"MOOD","value":"calm"}`, false},
		{"with another value in a second variable of that name", `{"name":"MOOD","value":"calm"}`, `{"name":"MOOD","value":"calm"},{"name":"MOOD","value":"wild"}`, false},
		{"with another value in a first variable of that name", `{"name":"MOOD","value":"calm"}`, `{"name":"MOOD","value":"wild"},{"name":"MOOD","value":"calm"}`, false},
		{"beside another's variables past the bound", `"env":[`, `"env":[` + strings.Repeat(`{"name":"THEIRS"},`, maxListRaw/18+1), false},
		{"with a key more in a value that is taken whole", `"matchLabels":{"app":"web"}`, `"matchLabels":{"app":"web","theirs":"x"}`, false},
		{"without managedFields", `"managedFields"`, `"others"`, false},
		{"with another's entry alone", `"manager":"` + FieldManager + `"`, `"manager":"helm"`, false},
		{"with an Update of Lodia's alone", `"operation":"Apply"`, `"operation":"Update"`, false},
		{"with a former field in an entry before Lodia's last", `"managedFields":[`, `"managedFields":[{"manager":"` + FieldManager + `","operation":"Apply","fieldsV1":{"f:spec":{"f:former":{}}}},`, false},
		{"with a former port under the number of one that stays", port, port + `,"k:{\"containerPort\":53,\"protocol\":\"UDP\"}":{".":{},"f:containerPort":{}}`, false},
		{"with a field that somebody else has taken", `"f:replicas":{},`, ``, false},
		{"with a former field in the place of one that somebody else has taken", `"f:replicas":{},`, `"f:former":{},`, false},
		{"with a former variable in the place of one that somebody else has taken", mood, strings.Replace(mood, "MOOD", "FORMER", 1), false},
		{"with an element of a list named by its value", mood, `"v:\"x\"":{}`, false},
		{"without fields", `,` + fields, ``, false},
		{"with fields that cannot be read beside those that can", `"managedFields":[`, `"managedFields":[{"manager":"` + FieldManager + `","operation":"Apply","fieldsV1":"x"},`, false},
		{"with fields past the bound", `"managedFields":[`, `"managedFields":[` + padded + padded, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if !strings.Contains(found, c.old) {
				t.Fatalf("the object has no %s", c.old)
			}
			o, err := tenantclient.Decode([]byte(strings.Replace(found, c.old, c.changed, 1)), nil, objectOf("Deployment", rendered))
			if err != nil || o.stands != c.stands {
				t.Errorf("an apply of the render would change nothing: %t, %v, want %t", o.stands, err, c.stands)
			}
		})
	}
}
