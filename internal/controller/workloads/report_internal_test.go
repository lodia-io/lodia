// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const digest = "@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func deploymentOf(component, image string, replicas int32, status appsv1.DeploymentStatus) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Generation: 3},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "konnectivity-server", Image: "registry.k8s.io/kas-network-proxy/proxy-server:v0.37.0"}},
				Containers:     []corev1.Container{{Name: "sidecar", Image: "registry.example/sidecar:v9.9.9"}, {Name: component, Image: image}},
			}},
		},
		Status: status,
	}
}

func TestTheVersionIsTheTagOfTheComponentsOwnImage(t *testing.T) {
	const image = "registry.k8s.io/kube-apiserver"
	for _, c := range []struct{ image, want string }{
		{image + ":v1.38.1", "v1.38.1"},
		{image + ":v1.38.1" + digest, "v1.38.1"},
		{"kube-apiserver:v1.38.1", "v1.38.1"},
		{"registry.example:5000/kube-apiserver:v1.38.1", "v1.38.1"},
		{"registry.example:5000/kube-apiserver:v10.100.1000", "v10.100.1000"},
		{image + ":v1.38.1234567890", "v1.38.1234567890"},
		{image + ":v1.38.12345678901", ""},
		{image, ""},
		{image + digest, ""},
		{image + ":latest", ""},
		{image + ":1.38.1", ""},
		{image + ":v1.38", ""},
		{image + ":v1.38.1-rc.1", ""},
		{image + ":v1.38.1_build", ""},
		{image + ":v1.38.x", ""},
		{image + ":v1.38.01", ""},
		{"registry.k8s.io/Kube-APIServer:v1.38.1", ""},
		{"", ""},
	} {
		d := deploymentOf(apiServer, c.image, 1, appsv1.DeploymentStatus{})
		if got := imageVersion(d, apiServer); got != c.want {
			t.Errorf("the version of %q is %q, want %q", c.image, got, c.want)
		}
	}
}

func TestTheVersionIsOfTheContainerNamedForTheComponent(t *testing.T) {
	d := deploymentOf(apiServer, "registry.k8s.io/kube-apiserver:v1.38.1", 1, appsv1.DeploymentStatus{})
	if got := imageVersion(d, apiServer); got != "v1.38.1" {
		t.Errorf("the version is %q beside a sidecar at v9.9.9 and an init container at v0.37.0, want v1.38.1", got)
	}
	if got := imageVersion(d, scheduler); got != "" {
		t.Errorf("the version of a container the Deployment does not have is %q", got)
	}
}

func TestAComponentReportsTheVersionOnlyOnceEveryReplicaRunsIt(t *testing.T) {
	const template = "registry.k8s.io/kube-controller-manager:v1.38.2"
	previous := lodiav1alpha1.ComponentStatus{
		RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(9)), ReadyReplicas: new(int32(9))},
		Version:      "v1.38.1",
	}
	for _, c := range []struct {
		name     string
		image    string
		replicas int32
		status   appsv1.DeploymentStatus
		previous lodiav1alpha1.ComponentStatus
		want     lodiav1alpha1.ComponentStatus
	}{
		{
			"every replica updated and available", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), Version: "v1.38.2"},
		},
		{
			"one of two replicas updated", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(1))), Version: previous.Version},
		},
		{
			"every replica updated and one not available", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 1, AvailableReplicas: 1}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 1, new(int32(1))), Version: previous.Version},
		},
		{
			"a surge that keeps the old replicas available", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 4, UpdatedReplicas: 2, ReadyReplicas: 4, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(0))), Version: previous.Version},
		},
		{
			"a generation the Deployment controller has not observed", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, nil), Version: previous.Version},
		},
		{
			"0 of 0 replicas", template, 0,
			appsv1.DeploymentStatus{ObservedGeneration: 3}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, new(int32(0))), Version: "v1.38.2"},
		},
		{
			"0 of 0 replicas, the generation not observed", template, 0,
			appsv1.DeploymentStatus{ObservedGeneration: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), Version: previous.Version},
		},
		{
			"a tag that is not a version", "registry.k8s.io/kube-controller-manager:latest", 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1))), Version: previous.Version},
		},
		{
			"a tag that is not a version, and no previous report", "registry.k8s.io/kube-controller-manager:latest", 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, lodiav1alpha1.ComponentStatus{},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1)))},
		},
		{
			"no previous report", template, 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, lodiav1alpha1.ComponentStatus{},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1))), Version: "v1.38.2"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := rolledOut(deploymentOf(controllerManager, c.image, c.replicas, c.status), controllerManager, c.previous, nil)
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("the report is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestAComponentWhoseDeploymentIsGoneKeepsItsReportWithNoReplicas(t *testing.T) {
	for _, c := range []struct {
		name     string
		previous lodiav1alpha1.ComponentStatus
		want     lodiav1alpha1.ComponentStatus
	}{
		{"a version", lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), Version: "v1.38.1"},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), Version: "v1.38.1"}},
		{"a roll after a restored member", lodiav1alpha1.ComponentStatus{MemberRestoreDetectionTime: &restoreAt},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), MemberRestoreDetectionTime: &restoreAt}},
		{"counts alone", lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2)))}, lodiav1alpha1.ComponentStatus{}},
		{"none", lodiav1alpha1.ComponentStatus{}, lodiav1alpha1.ComponentStatus{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := rolledOut(nil, apiServer, c.previous, &laterAt)
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("the report is %+v, want %+v", got, c.want)
			}
		})
	}
}

var (
	restoreAt = metav1.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	laterAt   = metav1.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC)
)

func TestARollAfterARestoredMemberIsReportedOnceEveryReplicaRunsTheValueRendered(t *testing.T) {
	rolled := appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
	for _, c := range []struct {
		name       string
		annotation string
		status     appsv1.DeploymentStatus
		want       *metav1.Time
	}{
		{"the value rendered, rolled out", annotated(laterAt), rolled, &laterAt},
		{"the value rendered, old pods still terminating", annotated(laterAt), appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2, TerminatingReplicas: new(int32(2))}, &laterAt},
		{"the value rendered, one replica not updated", annotated(laterAt), appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 2, AvailableReplicas: 2}, &restoreAt},
		{"the value rendered, the generation not observed", annotated(laterAt), appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}, &restoreAt},
		{"another value, rolled out", annotated(metav1.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)), rolled, &restoreAt},
		{"an older value, rolled out", annotated(restoreAt), rolled, &restoreAt},
		{"no value, rolled out", "", rolled, &restoreAt},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := deploymentOf(apiServer, "registry.k8s.io/kube-apiserver:v1.38.1", 2, c.status)
			if c.annotation != "" {
				d.Spec.Template.Annotations = map[string]string{lodiav1alpha1.MemberRestoreDetectionTimeAnnotation: c.annotation}
			}
			got := rolledOut(d, apiServer, lodiav1alpha1.ComponentStatus{MemberRestoreDetectionTime: &restoreAt}, &laterAt)
			if !equality.Semantic.DeepEqual(got.MemberRestoreDetectionTime, c.want) {
				t.Errorf("the report is %+v, want memberRestoreDetectionTime %v", got, c.want)
			}
		})
	}
}

func counts(total, ready int32, updated *int32) lodiav1alpha1.RolloutCount {
	return lodiav1alpha1.RolloutCount{DesiredReplicas: new(total), ReadyReplicas: new(ready), UpdatedReplicas: updated}
}

func TestWhileAnIssuerStepIsUnderWayTheAPIServersUpdatedCountLeavesOutOlderReplicas(t *testing.T) {
	const image = "registry.k8s.io/kube-apiserver:v1.38.1"
	for _, c := range []struct {
		name            string
		status          appsv1.DeploymentStatus
		updated, during int32
	}{
		{"a surge, the old replicas running", appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 4, UpdatedReplicas: 2, ReadyReplicas: 4, AvailableReplicas: 4}, 2, 0},
		{"the old replicas terminating", appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2, TerminatingReplicas: new(int32(1))}, 2, 1},
		{"rolled out", appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}, 2, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := &lodiav1alpha1.ControlPlane{}
			for stepping, want := range map[bool]int32{false: c.updated, true: c.during} {
				got := componentReports(cp, map[string]*appsv1.Deployment{
					apiServer:         deploymentOf(apiServer, image, 2, c.status),
					controllerManager: deploymentOf(controllerManager, image, 2, c.status),
				}, nil, stepping)
				if u := got.APIServer.UpdatedReplicas; u == nil || *u != want {
					t.Errorf("with a step under way %t the API server counts %d updated, want %d", stepping, ptr.Deref(u, -1), want)
				}
				if u := got.ControllerManager.UpdatedReplicas; u == nil || *u != c.updated {
					t.Errorf("with a step under way %t the controller manager counts %d updated, want %d", stepping, ptr.Deref(u, -1), c.updated)
				}
			}
		})
	}
}
