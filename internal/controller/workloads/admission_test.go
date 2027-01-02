// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/testenv"
)

func withAdmission(admission lodiav1alpha1.Admission) func(*lodiav1alpha1.ControlPlaneSpec) {
	return func(s *lodiav1alpha1.ControlPlaneSpec) { s.APIServer.Admission = admission }
}

func TestAFileThatOnlySomeSpecsHaveStaysAsItIsForTheReplicasOfTheOlderTemplateAndGoesAfterThem(t *testing.T) {
	t.Parallel()
	limits := lodiav1alpha1.EventRateLimit{Limits: []lodiav1alpha1.EventLimit{{Type: "Namespace", QPS: 500, Burst: 1000}}}
	podSecurity := lodiav1alpha1.PodSecurity{Defaults: &lodiav1alpha1.PodSecurityDefaults{Enforce: "baseline"}}
	cp := running(t, withAudit(policyOf("Metadata")), withAdmission(lodiav1alpha1.Admission{EventRateLimit: limits, PodSecurity: podSecurity}))
	for _, step := range []struct {
		edit   string
		change func(*lodiav1alpha1.ControlPlaneSpec)
		older  string
		left   []string
	}{
		{"the limits alone are taken away", withAdmission(lodiav1alpha1.Admission{PodSecurity: podSecurity}), "admission-config", []string{"audit-policy", "pod-security-config"}},
		{"admission is taken away", withAdmission(lodiav1alpha1.Admission{}), "pod-security-config", []string{"audit-policy"}},
		{"audit is taken away", withAudit(lodiav1alpha1.AuditPolicy{}), "audit-policy", nil},
	} {
		before, err := storedFile(t, cp, step.older)
		if err != nil {
			t.Fatalf("before %s: %v", step.edit, err)
		}
		update(t, cp, step.change)
		testenv.Eventually(t, func() error {
			var mounted []string
			for _, v := range deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Volumes {
				if v.Name == "audit-policy" || v.Name == "admission-config" {
					mounted = append(mounted, strings.TrimPrefix(v.ConfigMap.Name, cp.Name+"-"))
				}
			}
			if !slices.Equal(mounted, step.left) {
				return fmt.Errorf("once %s the API server's template mounts %q, want %q", step.edit, mounted, step.left)
			}
			return nil
		})
		reconcileNow(t, cp)
		during, err := storedFile(t, cp, step.older)
		if err != nil {
			t.Fatalf("once %s, before the rollout: %v", step.edit, err)
		}
		if during.UID != before.UID || !maps.Equal(during.Data, before.Data) {
			t.Errorf("once %s the replicas of the older template restart on\n%v\nwant\n%v", step.edit, during.Data, before.Data)
		}
		setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) {
			s.ObservedGeneration, s.Replicas, s.UpdatedReplicas, s.ReadyReplicas, s.AvailableReplicas = deployment(t, cp, "kube-apiserver").Generation, 2, 1, 2, 2
		})
		reconcileNow(t, cp)
		if beside, err := storedFile(t, cp, step.older); err != nil || beside.UID != before.UID {
			t.Errorf("once %s, beside a replica of the older template that still runs: the ConfigMap %s is %v, %v, want it as it was", step.edit, step.older, beside, err)
		}
		markAvailable(t, deployment(t, cp, "kube-apiserver"))
		testenv.Eventually(t, func() error {
			if _, err := storedFile(t, cp, step.older); !apierrors.IsNotFound(err) {
				return fmt.Errorf("the ConfigMap %s after the rollout once %s: %w", step.older, step.edit, err)
			}
			return nil
		})
		for _, kept := range step.left {
			if _, err := storedFile(t, cp, kept); err != nil {
				t.Errorf("once %s: %v", step.edit, err)
			}
		}
	}
}
