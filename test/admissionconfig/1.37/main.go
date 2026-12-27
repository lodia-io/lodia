// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command admissionconfig loads admission configurations as kube-apiserver of its module's minor does, for test/api (.claude/rules/upstream-types.md).
// It reads a JSON list of them from stdin.
// With the argument paths it writes the JSON paths of that minor's configurations of the two plugins instead.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/apis/apiserver/install"
	"k8s.io/kubernetes/plugin/pkg/admission/eventratelimit"
	eventratelimitinstall "k8s.io/kubernetes/plugin/pkg/admission/eventratelimit/apis/eventratelimit/install"
	eventratelimitv1alpha1 "k8s.io/kubernetes/plugin/pkg/admission/eventratelimit/apis/eventratelimit/v1alpha1"
	eventratelimitvalidation "k8s.io/kubernetes/plugin/pkg/admission/eventratelimit/apis/eventratelimit/validation"
	podsecurityload "k8s.io/pod-security-admission/admission/api/load"
	podsecurityscheme "k8s.io/pod-security-admission/admission/api/scheme"
	podsecurityv1 "k8s.io/pod-security-admission/admission/api/v1"
	podsecurityvalidation "k8s.io/pod-security-admission/admission/api/validation"
)

type verdict struct {
	Error string `json:"error,omitempty"`
	// Loaded is by the plugin's name.
	Loaded map[string]any `json:"loaded,omitempty"`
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
		paths(reflect.TypeFor[eventratelimitv1alpha1.Configuration](), ".eventRateLimit", out)
		paths(reflect.TypeFor[podsecurityv1.PodSecurityConfiguration](), ".podSecurity", out)
		return encoder.Encode(out)
	}
	if len(args) > 0 {
		return fmt.Errorf("unexpected arguments %q", args)
	}
	var files []string
	if err := json.NewDecoder(os.Stdin).Decode(&files); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "admissionconfig-")
	if err != nil {
		return err
	}
	verdicts, err := load(filepath.Join(dir, "admission-config.json"), files)
	if err := errors.Join(err, os.RemoveAll(dir)); err != nil {
		return err
	}
	return encoder.Encode(verdicts)
}

// load writes each file to name, since ReadAdmissionConfiguration opens it by its name.
func load(name string, files []string) ([]verdict, error) {
	out := make([]verdict, 0, len(files))
	for _, file := range files {
		if err := os.WriteFile(name, []byte(file), 0o600); err != nil {
			return nil, err
		}
		loaded, err := read(name)
		if err != nil {
			out = append(out, verdict{Error: err.Error()})
			continue
		}
		out = append(out, verdict{Loaded: loaded})
	}
	return out, nil
}

func read(name string) (map[string]any, error) {
	scheme := runtime.NewScheme()
	install.Install(scheme)
	provider, err := admission.ReadAdmissionConfiguration([]string{"EventRateLimit", "PodSecurity"}, name, scheme)
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	limits, err := provider.ConfigFor("EventRateLimit")
	if err != nil {
		return nil, err
	}
	if limits != nil {
		loaded, err := eventratelimit.LoadConfiguration(limits)
		if err != nil {
			return nil, err
		}
		if err := eventratelimitvalidation.ValidateConfiguration(loaded).ToAggregate(); err != nil {
			return nil, err
		}
		types, external := runtime.NewScheme(), &eventratelimitv1alpha1.Configuration{}
		eventratelimitinstall.Install(types)
		if err := types.Convert(loaded, external, nil); err != nil {
			return nil, err
		}
		out["EventRateLimit"] = external
	}
	levels, err := provider.ConfigFor("PodSecurity")
	if err != nil {
		return nil, err
	}
	if levels != nil {
		loaded, err := podsecurityload.LoadFromReader(levels)
		if err != nil {
			return nil, err
		}
		if err := podsecurityvalidation.ValidatePodSecurityConfiguration(loaded).ToAggregate(); err != nil {
			return nil, err
		}
		external := &podsecurityv1.PodSecurityConfiguration{}
		if err := podsecurityscheme.Scheme.Convert(loaded, external, nil); err != nil {
			return nil, err
		}
		out["PodSecurity"] = external
	}
	return out, nil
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
