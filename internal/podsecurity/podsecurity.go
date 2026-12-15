// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package podsecurity locks down the pods that Lodia renders (docs/decisions/control-plane-pods-locked-down.md).
package podsecurity

import corev1 "k8s.io/api/core/v1"

// Restricted is Pod Security's profile of that name, for every container of the pod.
func Restricted(pod *corev1.PodSpec) {
	pod.SecurityContext = &corev1.PodSecurityContext{
		RunAsUser:      new(int64(65532)),
		RunAsGroup:     new(int64(65532)),
		RunAsNonRoot:   new(true),
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
		for i := range containers {
			containers[i].SecurityContext = &corev1.SecurityContext{
				AllowPrivilegeEscalation: new(false),
				ReadOnlyRootFilesystem:   new(true),
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			}
		}
	}
}
