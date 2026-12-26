// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package admissionconfig_test

import (
	"slices"
	"testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/admissionconfig"
)

func file(t *testing.T, admission lodiav1alpha1.Admission) string {
	t.Helper()
	out, err := admissionconfig.File(admission)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestTheFileHoldsAPluginThatIsSetAndNoOther(t *testing.T) {
	limits := lodiav1alpha1.EventRateLimit{Limits: []lodiav1alpha1.EventLimit{{Type: "Namespace", QPS: 500, Burst: 1000, CacheSize: 2000}, {Type: "Server", QPS: 5000, Burst: 20000}}}
	levels := lodiav1alpha1.PodSecurity{
		Defaults:   &lodiav1alpha1.PodSecurityDefaults{Enforce: "baseline", EnforceVersion: "v1.38", Audit: "restricted", AuditVersion: "v1.37", Warn: "privileged", WarnVersion: "latest"},
		Exemptions: lodiav1alpha1.PodSecurityExemptions{Usernames: []string{"ci"}, Namespaces: []string{"storage"}, RuntimeClasses: []string{"kata"}},
	}
	const (
		limited = `{"name":"EventRateLimit","configuration":{"apiVersion":"eventratelimit.admission.k8s.io/v1alpha1","kind":"Configuration","limits":[` +
			`{"type":"Namespace","qps":500,"burst":1000,"cacheSize":2000},{"type":"Server","qps":5000,"burst":20000}]}}`
		leveled = `{"name":"PodSecurity","configuration":{"apiVersion":"pod-security.admission.config.k8s.io/v1","kind":"PodSecurityConfiguration",` +
			`"defaults":{"enforce":"baseline","enforce-version":"v1.38","audit":"restricted","audit-version":"v1.37","warn":"privileged","warn-version":"latest"},` +
			`"exemptions":{"usernames":["ci"],"namespaces":["kube-system","storage"],"runtimeClasses":["kata"]}}}`
		exempting = `{"name":"PodSecurity","configuration":{"apiVersion":"pod-security.admission.config.k8s.io/v1","kind":"PodSecurityConfiguration","exemptions":{"namespaces":["kube-system","storage"]}}}`
		defaulted = `{"name":"PodSecurity","configuration":{"apiVersion":"pod-security.admission.config.k8s.io/v1","kind":"PodSecurityConfiguration","defaults":{"warn":"restricted"},"exemptions":{"namespaces":["kube-system"]}}}`
	)
	for name, c := range map[string]struct {
		admission lodiav1alpha1.Admission
		plugins   string
	}{
		"limits":                         {lodiav1alpha1.Admission{EventRateLimit: limits}, limited},
		"levels and exemptions":          {lodiav1alpha1.Admission{PodSecurity: levels}, leveled},
		"both plugins":                   {lodiav1alpha1.Admission{EventRateLimit: limits, PodSecurity: levels}, limited + "," + leveled},
		"exemptions without levels":      {lodiav1alpha1.Admission{PodSecurity: lodiav1alpha1.PodSecurity{Exemptions: lodiav1alpha1.PodSecurityExemptions{Namespaces: []string{"storage"}}}}, exempting},
		"levels without exemptions":      {lodiav1alpha1.Admission{PodSecurity: lodiav1alpha1.PodSecurity{Defaults: &lodiav1alpha1.PodSecurityDefaults{Warn: "restricted"}}}, defaulted},
		"kube-system among the exempted": {lodiav1alpha1.Admission{PodSecurity: lodiav1alpha1.PodSecurity{Exemptions: lodiav1alpha1.PodSecurityExemptions{Namespaces: []string{"storage", "kube-system"}}}}, exempting},
	} {
		want := `{"apiVersion":"apiserver.config.k8s.io/v1","kind":"AdmissionConfiguration","plugins":[` + c.plugins + `]}`
		if got := file(t, c.admission); got != want {
			t.Errorf("%s: the file is\n%s\nwant\n%s", name, got, want)
		}
	}
}

func TestTheOrderOfListsThatTheAPITakesInAnyOrderChangesNeitherTheFileNorTheSpec(t *testing.T) {
	admission := func() lodiav1alpha1.Admission {
		return lodiav1alpha1.Admission{
			EventRateLimit: lodiav1alpha1.EventRateLimit{Limits: []lodiav1alpha1.EventLimit{{Type: "User", QPS: 1, Burst: 1}, {Type: "Server", QPS: 2, Burst: 2}}},
			PodSecurity: lodiav1alpha1.PodSecurity{Exemptions: lodiav1alpha1.PodSecurityExemptions{
				Usernames: []string{"b", "a"}, Namespaces: []string{"z", "kube-system", "a"}, RuntimeClasses: []string{"kata", "gvisor"},
			}},
		}
	}
	given, reversed := admission(), admission()
	slices.Reverse(reversed.EventRateLimit.Limits)
	slices.Reverse(reversed.PodSecurity.Exemptions.Usernames)
	slices.Reverse(reversed.PodSecurity.Exemptions.Namespaces)
	slices.Reverse(reversed.PodSecurity.Exemptions.RuntimeClasses)
	if one, other := file(t, given), file(t, reversed); one != other {
		t.Errorf("the lists as given render\n%s\nand reversed\n%s", one, other)
	}
	if exempt := given.PodSecurity.Exemptions; given.EventRateLimit.Limits[0].Type != "User" || !slices.Equal(exempt.Usernames, []string{"b", "a"}) || !slices.Equal(exempt.Namespaces, []string{"z", "kube-system", "a"}) {
		t.Errorf("the render left the spec at %+v", given)
	}
}
