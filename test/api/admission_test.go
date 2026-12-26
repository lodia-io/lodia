// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"maps"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/admissionconfig"
)

func TestAnAdmissionOutOfItsBoundsIsRefusedWithWhatItMustBe(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	const (
		limits = "spec.apiServer.admission.eventRateLimit.limits"
		levels = "spec.apiServer.admission.podSecurity"
		few    = "Too few: 0: must have at least 1 item"
	)
	limit := func(change map[string]any, without ...string) map[string]any {
		one := map[string]any{"type": "Namespace", "qps": int64(5), "burst": int64(10)}
		maps.Copy(one, change)
		for _, field := range without {
			delete(one, field)
		}
		return map[string]any{"eventRateLimit": map[string]any{"limits": []any{one}}}
	}
	podSecurity := func(value map[string]any) map[string]any { return map[string]any{"podSecurity": value} }
	for _, c := range []struct {
		name      string
		admission map[string]any
		want      string
	}{
		{"nothing", map[string]any{}, few},
		{"no limits", map[string]any{"eventRateLimit": map[string]any{}}, limits + ": Required value"},
		{"an empty list of limits", map[string]any{"eventRateLimit": map[string]any{"limits": []any{}}}, few},
		{"a limit without type", limit(nil, "type"), limits + "[0].type: Required value"},
		{"a limit without qps", limit(nil, "qps"), limits + "[0].qps: Required value"},
		{"a limit without burst", limit(nil, "burst"), limits + "[0].burst: Required value"},
		{"qps past an int32", limit(map[string]any{"qps": int64(1) << 31}), "less than or equal to 2147483647"},
		{"burst past an int32", limit(map[string]any{"burst": int64(1) << 31}), "less than or equal to 2147483647"},
		{"cacheSize past its bound", limit(map[string]any{"cacheSize": int64(65537)}), "less than or equal to 65536"},
		{"cacheSize on Server", limit(map[string]any{"type": "Server", "cacheSize": int64(1)}), "Server has one bucket, so it takes no cacheSize"},
		{"an empty podSecurity", podSecurity(map[string]any{}), few},
		{"empty exemptions", podSecurity(map[string]any{"exemptions": map[string]any{}}), few},
		{"a version without v", podSecurity(map[string]any{"defaults": map[string]any{"enforceVersion": "1.38"}}), levels + `.defaults.enforceVersion: Invalid value: "1.38": must be latest or a minor such as v1.38`},
		{"a namespace in capitals", podSecurity(map[string]any{"exemptions": map[string]any{"namespaces": []any{"CI"}}}), levels + `.exemptions.namespaces[0]: Invalid value: "CI": must be the name of a namespace`},
		{"a RuntimeClass in capitals", podSecurity(map[string]any{"exemptions": map[string]any{"runtimeClasses": []any{"Kata"}}}), levels + `.exemptions.runtimeClasses[0]: Invalid value: "Kata": must be the name of a RuntimeClass`},
	} {
		t.Run(c.name, func(t *testing.T) {
			obj := example(t, "controlplane-single.yaml", "admission")
			set(t, obj, c.admission, "spec", "apiServer", "admission")
			expect(t, k8s.Create(context.Background(), obj, client.DryRunAll), c.want)
		})
	}
}

func TestThePluginFlagsCannotContradictAdmission(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	const (
		enable, disable = "enable-admission-plugins", "disable-admission-plugins"
		unlimited       = "EventRateLimit does not start without limits: set admission.eventRateLimit"
		limited         = "disable-admission-plugins cannot name EventRateLimit while admission.eventRateLimit is set"
		leveled         = "disable-admission-plugins cannot name PodSecurity while admission.podSecurity is set"
	)
	eventRateLimit := map[string]any{"limits": []any{map[string]any{"type": "Namespace", "qps": int64(5), "burst": int64(10)}}}
	podSecurity := map[string]any{"defaults": map[string]any{"enforce": "baseline"}}
	for _, c := range []struct {
		name        string
		admission   map[string]any
		flag, value string
		want        string
	}{
		{"EventRateLimit enabled without admission", nil, enable, "EventRateLimit", unlimited},
		{"EventRateLimit enabled among others without limits", map[string]any{"podSecurity": podSecurity}, enable, "AlwaysPullImages,EventRateLimit,PodSecurity", unlimited},
		{"EventRateLimit enabled with limits", map[string]any{"eventRateLimit": eventRateLimit}, enable, "AlwaysPullImages,EventRateLimit", ""},
		{"a plugin whose name holds EventRateLimit", nil, enable, "MyEventRateLimit,EventRateLimits", ""},
		{"EventRateLimit disabled with limits", map[string]any{"eventRateLimit": eventRateLimit}, disable, "DefaultStorageClass,EventRateLimit", limited},
		{"EventRateLimit disabled without limits", map[string]any{"podSecurity": podSecurity}, disable, "EventRateLimit", ""},
		{"PodSecurity disabled with podSecurity", map[string]any{"podSecurity": podSecurity}, disable, "PodSecurity,DefaultStorageClass", leveled},
		{"PodSecurity disabled without podSecurity", map[string]any{"eventRateLimit": eventRateLimit}, disable, "PodSecurity", ""},
		{"another plugin disabled with both", map[string]any{"eventRateLimit": eventRateLimit, "podSecurity": podSecurity}, disable, "DefaultStorageClass", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			obj := example(t, "controlplane-single.yaml", "plugins")
			if c.admission != nil {
				set(t, obj, c.admission, "spec", "apiServer", "admission")
			}
			set(t, obj, []any{map[string]any{"name": "max-requests-inflight", "value": "800"}, map[string]any{"name": c.flag, "value": c.value}}, "spec", "apiServer", "extraArgs")
			expect(t, k8s.Create(context.Background(), obj, client.DryRunAll), c.want)
		})
	}
}

func TestPodSecurityDefaultsAreWrittenAsEveryMinorWouldFillThemIn(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	obj := example(t, "controlplane-single.yaml", "defaults")
	set(t, obj, map[string]any{}, "spec", "apiServer", "admission", "podSecurity", "defaults")
	if err := k8s.Create(context.Background(), obj, client.DryRunAll); err != nil {
		t.Fatal(err)
	}
	written, _, err := unstructured.NestedMap(obj.Object, "spec", "apiServer", "admission", "podSecurity", "defaults")
	if err != nil {
		t.Fatal(err)
	}
	file, err := admissionconfig.File(lodiav1alpha1.Admission{PodSecurity: lodiav1alpha1.PodSecurity{Defaults: &lodiav1alpha1.PodSecurityDefaults{}}})
	if err != nil {
		t.Fatal(err)
	}
	for minor, v := range verdictsOf[admissionVerdict](t, "admissionconfig", []string{string(file)}) {
		loaded, _, err := unstructured.NestedMap(v[0].Loaded, "PodSecurity", "defaults")
		if err != nil {
			t.Fatal(err)
		}
		filled := map[string]any{}
		for field, value := range loaded {
			filled[strings.Replace(field, "-version", "Version", 1)] = value
		}
		if len(filled) != 6 || !maps.Equal(filled, written) {
			t.Errorf("kube-apiserver %s fills in %v, the schema writes %v", minor, filled, written)
		}
	}
}
