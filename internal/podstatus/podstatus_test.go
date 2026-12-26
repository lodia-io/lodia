// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package podstatus_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"go.lodia.io/lodia/internal/podstatus"
)

func TestAPodThatDoesNotStartSaysWhatTheSchedulerOrTheKubeletSaysOfIt(t *testing.T) {
	const image = `Back-off pulling image "registry.example/kube-apiserver:v1.38.1"`
	waits := func(name, reason, message string) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: name, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}}
	}
	runs := corev1.ContainerStatus{Name: "runs", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}
	scheduled := func(status corev1.ConditionStatus, message string) []corev1.PodCondition {
		return []corev1.PodCondition{{Type: corev1.PodScheduled, Status: status, Reason: "Unschedulable", Message: message}}
	}
	for _, c := range []struct {
		name                       string
		conditions                 []corev1.PodCondition
		init, containers           []corev1.ContainerStatus
		unstarted, container, says string
	}{
		{name: "no node takes it", conditions: scheduled(corev1.ConditionFalse, "0/3 nodes are available: 3 Insufficient memory."), unstarted: "is not scheduled: 0/3 nodes are available: 3 Insufficient memory."},
		{name: "its image is not there", conditions: scheduled(corev1.ConditionTrue, ""), containers: []corev1.ContainerStatus{runs, waits("kube-apiserver", "ImagePullBackOff", image)},
			unstarted: "waits: ImagePullBackOff: " + image, container: "kube-apiserver", says: "ImagePullBackOff: " + image},
		{name: "a signed URL", containers: []corev1.ContainerStatus{waits("etcd", "ErrImagePull", `failed to do request: Get "https://blobs.example/sha256/ab?X-Amz-Signature=0123": EOF`)},
			unstarted: `waits: ErrImagePull: failed to do request: Get "https://blobs.example/sha256/ab": EOF`, container: "etcd", says: `ErrImagePull: failed to do request: Get "https://blobs.example/sha256/ab": EOF`},
		{name: "a reason alone", containers: []corev1.ContainerStatus{waits("etcd", "CreateContainerError", "\n\u200b")}, unstarted: "waits: CreateContainerError", container: "etcd", says: "CreateContainerError"},
		{name: "an init container before the others", init: []corev1.ContainerStatus{waits("install", "InvalidImageName", "")}, containers: []corev1.ContainerStatus{waits("check", "PodInitializing", "")},
			unstarted: "waits: InvalidImageName", container: "install", says: "InvalidImageName"},
		{name: "containers that are being made", init: []corev1.ContainerStatus{waits("install", "PodInitializing", "")}, containers: []corev1.ContainerStatus{waits("check", "ContainerCreating", ""), waits("other", "", "")}},
		{name: "one that runs", conditions: scheduled(corev1.ConditionTrue, ""), containers: []corev1.ContainerStatus{runs}},
	} {
		t.Run(c.name, func(t *testing.T) {
			pod := &corev1.Pod{Status: corev1.PodStatus{Conditions: c.conditions, InitContainerStatuses: c.init, ContainerStatuses: c.containers}}
			if got := podstatus.Unstarted(pod); got != c.unstarted {
				t.Errorf("Unstarted is %q, want %q", got, c.unstarted)
			}
			if container, why := podstatus.Waiting(pod); container != c.container || why != c.says {
				t.Errorf("Waiting is %q, %q, want %q, %q", container, why, c.container, c.says)
			}
		})
	}
}

func TestTheTimeBetweenTwoLooksDoublesFrom15sToFiveMinutes(t *testing.T) {
	for stood, want := range map[time.Duration]time.Duration{
		-time.Minute: 15 * time.Second, 0: 15 * time.Second, 15 * time.Second: 30 * time.Second, 45 * time.Second: time.Minute, 4 * time.Minute: 255 * time.Second, time.Hour: 5 * time.Minute,
	} {
		if got := podstatus.Again(stood); got != want {
			t.Errorf("after %s the next look comes in %s, want %s", stood, got, want)
		}
	}
}
