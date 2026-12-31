// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package goruntime_test

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"go.lodia.io/lodia/internal/goruntime"
)

func TestEnv(t *testing.T) {
	limited := func(memory string) corev1.ResourceRequirements {
		return corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)}}
	}
	set := func(value string) []corev1.EnvVar { return []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: value}} }
	for _, c := range []struct {
		name       string
		resources  corev1.ResourceRequirements
		want, etcd []corev1.EnvVar
	}{
		{"10Gi", limited("10Gi"), set("9663676416"), set("8053063680")},
		{"1Ei", limited("1Ei"), set("1037629354146162273"), set("864691128455135232")},
		{"1e19, whose Value is 0", limited("1e19"), nil, nil},
		{"a zero limit", limited("0"), nil, nil},
		{"no limit", corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}}, nil, nil},
		{"a CPU limit alone", corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := goruntime.Env(c.resources); !slices.Equal(got, c.want) {
				t.Errorf("got %v, want %v", got, c.want)
			}
			if got := goruntime.EtcdEnv(c.resources); !slices.Equal(got, c.etcd) {
				t.Errorf("etcd got %v, want %v", got, c.etcd)
			}
		})
	}
}
