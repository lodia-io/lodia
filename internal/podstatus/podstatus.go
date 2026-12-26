// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package podstatus says why a pod does not start, and how often to look at pods that no watch brings.
package podstatus

import (
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"go.lodia.io/lodia/internal/apistatus"
)

// First and Most bound the time between two looks.
const (
	First = 15 * time.Second
	Most  = 5 * time.Minute
)

// Again is the time to the next look from one at pods that had stood still for stood.
// It doubles with each look, as the kubelet's does between restarts, from 10 seconds to five minutes
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kubelet.go#L172-L173, https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/apis/config/v1beta1/defaults.go#L45).
func Again(stood time.Duration) time.Duration {
	return min(Most, max(First, stood+First))
}

func Ready(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

// Unstarted says why pod does not start, to follow its name, and is empty while nothing keeps it.
func Unstarted(pod *corev1.Pod) string {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			return "is not scheduled: " + apistatus.Line(c.Message)
		}
	}
	if _, why := Waiting(pod); why != "" {
		return "waits: " + why
	}
	return ""
}

// Waiting is the first container of pod that the kubelet cannot start, and why.
func Waiting(pod *corev1.Pod) (container, why string) {
	for _, c := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		waiting := c.State.Waiting
		// The last two are of a container whose turn comes
		// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/kubelet_pods.go#L2787-L2791).
		if waiting == nil || slices.Contains([]string{"", "ContainerCreating", "PodInitializing"}, waiting.Reason) {
			continue
		}
		if message := strings.TrimSpace(waiting.Message); message != "" {
			return c.Name, waiting.Reason + ": " + apistatus.Line(message)
		}
		return c.Name, waiting.Reason
	}
	return "", ""
}
