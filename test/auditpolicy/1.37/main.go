// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command auditpolicy loads audit policies as kube-apiserver of its module's
// minor loads its --audit-policy-file, for test/api's differential and drift
// tests; each minor Lodia runs has a module of its own, which requires that
// minor's k8s.io/apiserver and nothing of Lodia's.
//
// With no argument it reads a JSON list of policy files from stdin and writes a
// JSON list of verdicts in their order: the loader's error, or the policy it
// loaded as audit.k8s.io/v1. With the argument paths it writes the JSON paths
// of its audit.k8s.io/v1 Policy, each with its kind.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/audit/policy"
)

type verdict struct {
	Error  string          `json:"error,omitempty"`
	Policy *auditv1.Policy `json:"policy,omitempty"`
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	encoder := json.NewEncoder(os.Stdout)
	if len(args) == 1 && args[0] == "paths" {
		out := map[string]string{}
		paths(reflect.TypeFor[auditv1.Policy](), "", out)
		return encoder.Encode(out)
	}
	if len(args) > 0 {
		return fmt.Errorf("unexpected arguments %q", args)
	}
	var files []string
	if err := json.NewDecoder(os.Stdin).Decode(&files); err != nil {
		return err
	}
	out := make([]verdict, 0, len(files))
	for _, file := range files {
		out = append(out, load([]byte(file)))
	}
	return encoder.Encode(out)
}

func load(file []byte) verdict {
	loaded, err := policy.LoadPolicyFromBytes(file)
	if err != nil {
		return verdict{Error: err.Error()}
	}
	external := &auditv1.Policy{}
	if err := audit.Scheme.Convert(loaded, external, nil); err != nil {
		return verdict{Error: "convert the loaded policy: " + err.Error()}
	}
	return verdict{Policy: external}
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
