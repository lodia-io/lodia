// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestRequirementsMergeByName(t *testing.T) {
	list := func(pairs ...string) corev1.ResourceList {
		out := corev1.ResourceList{}
		for i := 0; i < len(pairs); i += 2 {
			out[corev1.ResourceName(pairs[i])] = resource.MustParse(pairs[i+1])
		}
		return out
	}
	defaults := lodiav1alpha1.Resources{
		Requests: list("cpu", "100m", "memory", "256Mi", "ephemeral-storage", "1Gi"),
		Limits:   list("memory", "4Gi", "ephemeral-storage", "2Gi"),
	}
	for _, c := range []struct {
		name     string
		override *lodiav1alpha1.Resources
		want     corev1.ResourceRequirements
	}{
		{"nil gives the defaults", nil, corev1.ResourceRequirements{Requests: defaults.Requests, Limits: defaults.Limits}},
		{"empty gives the defaults", &lodiav1alpha1.Resources{}, corev1.ResourceRequirements{Requests: defaults.Requests, Limits: defaults.Limits}},
		{
			"a request and limit named together replace the default's pair",
			&lodiav1alpha1.Resources{Requests: list("memory", "1Gi"), Limits: list("memory", "8Gi")},
			corev1.ResourceRequirements{
				Requests: list("cpu", "100m", "memory", "1Gi", "ephemeral-storage", "1Gi"),
				Limits:   list("memory", "8Gi", "ephemeral-storage", "2Gi"),
			},
		},
		{
			"a limit named alone leaves no request of its name",
			&lodiav1alpha1.Resources{Limits: list("memory", "8Gi")},
			corev1.ResourceRequirements{
				Requests: list("cpu", "100m", "ephemeral-storage", "1Gi"),
				Limits:   list("memory", "8Gi", "ephemeral-storage", "2Gi"),
			},
		},
		{
			"a request named alone leaves no limit of its name",
			&lodiav1alpha1.Resources{Requests: list("cpu", "2")},
			corev1.ResourceRequirements{
				Requests: list("cpu", "2", "memory", "256Mi", "ephemeral-storage", "1Gi"),
				Limits:   list("memory", "4Gi", "ephemeral-storage", "2Gi"),
			},
		},
		{
			"a name the defaults lack is added",
			&lodiav1alpha1.Resources{Limits: list("cpu", "4")},
			corev1.ResourceRequirements{
				Requests: list("memory", "256Mi", "ephemeral-storage", "1Gi"),
				Limits:   list("cpu", "4", "memory", "4Gi", "ephemeral-storage", "2Gi"),
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := c.override.Requirements(defaults)
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
	t.Run("no defaults and no override give no requests and no limits", func(t *testing.T) {
		if got := (*lodiav1alpha1.Resources)(nil).Requirements(lodiav1alpha1.Resources{}); got.Requests != nil || got.Limits != nil {
			t.Errorf("got %v, want neither", got)
		}
	})
	t.Run("the merge copies its quantities", func(t *testing.T) {
		override := &lodiav1alpha1.Resources{Limits: list("memory", "8Gi")}
		got := override.Requirements(defaults)
		got.Requests[corev1.ResourceCPU] = resource.MustParse("1")
		got.Limits[corev1.ResourceMemory] = resource.MustParse("1Gi")
		if defaults.Requests.Cpu().String() != "100m" || override.Limits.Memory().String() != "8Gi" {
			t.Errorf("the merge shares its maps: defaults %v, override %v", defaults.Requests, override.Limits)
		}
	})
}
