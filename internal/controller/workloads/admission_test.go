// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"fmt"
	"maps"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/testenv"
)

func withAdmission(admission lodiav1alpha1.Admission) func(*lodiav1alpha1.ControlPlaneSpec) {
	return func(s *lodiav1alpha1.ControlPlaneSpec) {
		if s.APIServer == nil {
			s.APIServer = &lodiav1alpha1.APIServer{}
		}
		s.APIServer.Admission = admission
	}
}

func TestAnAdmissionFileStaysAsItIsForTheReplicasOfTheOlderTemplateAndGoesAfterThem(t *testing.T) {
	limits := lodiav1alpha1.EventRateLimit{Limits: []lodiav1alpha1.EventLimit{{Type: "Namespace", QPS: 500, Burst: 1000}}}
	podSecurity := lodiav1alpha1.PodSecurity{Defaults: &lodiav1alpha1.PodSecurityDefaults{Enforce: "baseline"}}
	cp := running(t, withAudit(policyOf("Metadata")), withAdmission(lodiav1alpha1.Admission{EventRateLimit: limits, PodSecurity: podSecurity}))
	file := func(suffix string) (*corev1.ConfigMap, error) {
		c := &corev1.ConfigMap{}
		return c, k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + suffix}, c)
	}
	for _, step := range []struct {
		edit         string
		admission    lodiav1alpha1.Admission
		older, newer string
	}{
		{"the limits alone are taken away", lodiav1alpha1.Admission{PodSecurity: podSecurity}, "admission-config", "pod-security-config"},
		{"admission is taken away", lodiav1alpha1.Admission{}, "pod-security-config", ""},
	} {
		before, err := file(step.older)
		if err != nil {
			t.Fatalf("before %s: %v", step.edit, err)
		}
		update(t, cp, withAdmission(step.admission))
		testenv.Eventually(t, func() error {
			mounted := ""
			for _, v := range deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Volumes {
				if v.Name == "admission-config" {
					mounted = v.ConfigMap.Name
				}
			}
			want := ""
			if step.newer != "" {
				want = cp.Name + "-" + step.newer
			}
			if mounted != want {
				return fmt.Errorf("once %s the API server's template mounts %q, want %q", step.edit, mounted, want)
			}
			return nil
		})
		reconcileNow(t, cp)
		during, err := file(step.older)
		if err != nil {
			t.Fatalf("once %s, before the rollout: %v", step.edit, err)
		}
		if during.UID != before.UID || !maps.Equal(during.Data, before.Data) {
			t.Errorf("once %s the replicas of the older template restart on\n%v\nwant\n%v", step.edit, during.Data, before.Data)
		}
		markAvailable(t, deployment(t, cp, "kube-apiserver"))
		testenv.Eventually(t, func() error {
			if _, err := file(step.older); !apierrors.IsNotFound(err) {
				return fmt.Errorf("the ConfigMap %s after the rollout once %s: %w", step.older, step.edit, err)
			}
			return nil
		})
		for _, kept := range []string{"audit-policy", step.newer} {
			if _, err := file(kept); kept != "" && err != nil {
				t.Errorf("once %s: %v", step.edit, err)
			}
		}
	}
}
