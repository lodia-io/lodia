// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package schedulerconfig_test

import (
	"testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/schedulerconfig"
)

func TestTheFileOfNoStrategyNamesTheKubeconfigAlone(t *testing.T) {
	got, err := schedulerconfig.File("/etc/lodia/kubeconfig/kubeconfig", lodiav1alpha1.NodeResourcesFit{})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"apiVersion":"kubescheduler.config.k8s.io/v1","kind":"KubeSchedulerConfiguration","clientConnection":{"kubeconfig":"/etc/lodia/kubeconfig/kubeconfig"}}`
	if string(got) != want {
		t.Errorf("the file is\n%s\nwant\n%s", got, want)
	}
}

func TestTheFileOfAStrategyGivesTheDefaultProfileThatStrategyAsItStands(t *testing.T) {
	for name, c := range map[string]struct {
		strategy lodiav1alpha1.ScoringStrategy
		want     string
	}{
		"MostAllocated": {
			lodiav1alpha1.ScoringStrategy{Type: "MostAllocated", Resources: []lodiav1alpha1.ScoringResource{{Name: "cpu", Weight: 1}, {Name: "memory", Weight: 1}}},
			`{"type":"MostAllocated","resources":[{"name":"cpu","weight":1},{"name":"memory","weight":1}]}`,
		},
		"LeastAllocated": {
			lodiav1alpha1.ScoringStrategy{Type: "LeastAllocated", Resources: []lodiav1alpha1.ScoringResource{{Name: "nvidia.com/gpu", Weight: 100}, {Name: "cpu", Weight: 3}}},
			`{"type":"LeastAllocated","resources":[{"name":"nvidia.com/gpu","weight":100},{"name":"cpu","weight":3}]}`,
		},
	} {
		got, err := schedulerconfig.File("/etc/lodia/kubeconfig/kubeconfig", lodiav1alpha1.NodeResourcesFit{ScoringStrategy: c.strategy})
		if err != nil {
			t.Fatal(err)
		}
		want := `{"apiVersion":"kubescheduler.config.k8s.io/v1","kind":"KubeSchedulerConfiguration","clientConnection":{"kubeconfig":"/etc/lodia/kubeconfig/kubeconfig"},"profiles":[{"schedulerName":"default-scheduler","pluginConfig":[{"name":"NodeResourcesFit","args":{"scoringStrategy":` + c.want + `}}]}]}`
		if string(got) != want {
			t.Errorf("%s: the file is\n%s\nwant\n%s", name, got, want)
		}
	}
}
