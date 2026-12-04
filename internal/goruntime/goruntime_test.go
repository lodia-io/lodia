// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package goruntime_test

import (
	"slices"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"go.lodia.io/lodia/internal/goruntime"
)

func TestEnv(t *testing.T) {
	limited := func(memory string) corev1.ResourceRequirements {
		return corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)}}
	}
	for _, c := range []struct {
		name      string
		resources corev1.ResourceRequirements
		lowGC     bool
		want      []corev1.EnvVar
	}{
		{"10Gi", limited("10Gi"), false, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "9663676416"}}},
		{"10Gi with GOGC", limited("10Gi"), true, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "9663676416"}, {Name: "GOGC", Value: "50"}}},
		{"1Ei", limited("1Ei"), false, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "1037629354146162273"}}},
		{"1e19, whose Value is 0", limited("1e19"), false, nil},
		{"a zero limit", limited("0"), false, nil},
		{"no limit", corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}}, true, []corev1.EnvVar{{Name: "GOGC", Value: "50"}}},
		{"a CPU limit alone", corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}, false, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := goruntime.Env(c.resources, c.lowGC)
			if !slices.Equal(got, c.want) {
				t.Fatalf("got %v, want %v", got, c.want)
			}
			for _, env := range got {
				if env.Name != "GOMEMLIMIT" {
					continue
				}
				if n, err := strconv.ParseInt(env.Value, 10, 64); err != nil || n <= 0 {
					t.Errorf("GOMEMLIMIT %q is not the positive decimal bytes Go reads: %v", env.Value, err)
				}
			}
		})
	}
}
