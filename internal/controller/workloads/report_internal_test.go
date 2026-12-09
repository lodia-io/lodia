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
		{image + ":v1.37.1", "v1.37.1"},
		{image + ":v1.37.1" + digest, "v1.37.1"},
		{"kube-apiserver:v1.37.1", "v1.37.1"},
		{"registry.example:5000/kube-apiserver:v1.37.1", "v1.37.1"},
		{"registry.example:5000/kube-apiserver:v10.100.1000", "v10.100.1000"},
		{image + ":v1.37.1234567890", "v1.37.1234567890"},
		{image + ":v1.37.12345678901", ""},
		{image, ""},
		{image + digest, ""},
		{image + ":latest", ""},
		{image + ":1.37.1", ""},
		{image + ":v1.37", ""},
		{image + ":v1.37.1-rc.1", ""},
		{image + ":v1.37.1_build", ""},
		{image + ":v1.37.x", ""},
		{image + ":v1.37.01", ""},
		{"registry.k8s.io/Kube-APIServer:v1.37.1", ""},
		{"", ""},
	} {
		d := deploymentOf(apiServer, c.image, 1, appsv1.DeploymentStatus{})
		if got := imageVersion(d, apiServer); got != c.want {
			t.Errorf("the version of %q is %q, want %q", c.image, got, c.want)
		}
	}
}

func TestTheVersionIsOfTheContainerNamedForTheComponent(t *testing.T) {
	d := deploymentOf(apiServer, "registry.k8s.io/kube-apiserver:v1.37.1", 1, appsv1.DeploymentStatus{})
	if got := imageVersion(d, apiServer); got != "v1.37.1" {
		t.Errorf("the version is %q beside a sidecar at v9.9.9 and an init container at v0.37.0, want v1.37.1", got)
	}
	if got := imageVersion(d, scheduler); got != "" {
		t.Errorf("the version of a container the Deployment does not have is %q", got)
	}
}

func TestAComponentReportsTheVersionOnlyOnceEveryReplicaRunsIt(t *testing.T) {
	const template = "registry.k8s.io/kube-controller-manager:v1.37.2"
	previous := lodiav1alpha1.ComponentStatus{
		RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(9)), ReadyReplicas: new(int32(9))},
		Rendered:     lodiav1alpha1.Rendered{Version: "v1.37.1", OperatorRevision: "kept"},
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
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), Rendered: lodiav1alpha1.Rendered{Version: "v1.37.2", OperatorRevision: "kept"}},
		},
		{
			"one of two replicas updated", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(1))), Rendered: previous.Rendered},
		},
		{
			"every replica updated and one not available", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 1, AvailableReplicas: 1}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 1, new(int32(1))), Rendered: previous.Rendered},
		},
		{
			"a surge that keeps the old replicas available", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 4, UpdatedReplicas: 2, ReadyReplicas: 4, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(0))), Rendered: previous.Rendered},
		},
		{
			"a generation the Deployment controller has not observed", template, 2,
			appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, nil), Rendered: previous.Rendered},
		},
		{
			"0 of 0 replicas", template, 0,
			appsv1.DeploymentStatus{ObservedGeneration: 3}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, new(int32(0))), Rendered: lodiav1alpha1.Rendered{Version: "v1.37.2", OperatorRevision: "kept"}},
		},
		{
			"0 of 0 replicas, the generation not observed", template, 0,
			appsv1.DeploymentStatus{ObservedGeneration: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), Rendered: previous.Rendered},
		},
		{
			"a tag that is not a version", "registry.k8s.io/kube-controller-manager:latest", 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1))), Rendered: previous.Rendered},
		},
		{
			"a tag that is not a version, and no previous report", "registry.k8s.io/kube-controller-manager:latest", 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, lodiav1alpha1.ComponentStatus{},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1)))},
		},
		{
			"no previous report", template, 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, lodiav1alpha1.ComponentStatus{},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1))), Rendered: lodiav1alpha1.Rendered{Version: "v1.37.2"}},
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
		{"a version", lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), Rendered: lodiav1alpha1.Rendered{Version: "v1.37.1"}},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), Rendered: lodiav1alpha1.Rendered{Version: "v1.37.1"}}},
		{"a revision", lodiav1alpha1.ComponentStatus{Rendered: lodiav1alpha1.Rendered{OperatorRevision: "v0.1.0+abc"}},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), Rendered: lodiav1alpha1.Rendered{OperatorRevision: "v0.1.0+abc"}}},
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
			d := deploymentOf(apiServer, "registry.k8s.io/kube-apiserver:v1.37.1", 2, c.status)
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

func TestTheAPIServerReportsTheEndpointItsDeploymentWasLastWrittenFor(t *testing.T) {
	at := func(host string) lodiav1alpha1.EndpointStatus {
		return lodiav1alpha1.EndpointStatus{
			APIServer:    lodiav1alpha1.HostPort{Host: host, Port: 31443},
			Konnectivity: lodiav1alpha1.HostPort{Host: host, Port: 31132},
			InCluster:    lodiav1alpha1.HostPort{Host: host, Port: 31443},
		}
	}
	before, moved, none := at("192.0.2.99"), at("192.0.2.77"), lodiav1alpha1.EndpointStatus{}
	const image = "registry.k8s.io/kube-apiserver:v1.37.1"
	rolled := appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
	rolling := appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 4, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
	reported := lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), Rendered: lodiav1alpha1.Rendered{Version: "v1.37.1", OperatorRevision: "r1"}}
	neverRolled := lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 0, new(int32(0)))}
	for _, c := range []struct {
		name       string
		previous   *lodiav1alpha1.APIServerStatus
		deployment *appsv1.Deployment
		rendered   *lodiav1alpha1.EndpointStatus
		want       *lodiav1alpha1.EndpointStatus
	}{
		{"rendered for a move, its roll under way", &lodiav1alpha1.APIServerStatus{ComponentStatus: reported, Endpoint: before}, deploymentOf(apiServer, image, 2, rolling), &moved, &moved},
		{"rendered, the Deployment not in the cache", &lodiav1alpha1.APIServerStatus{ComponentStatus: reported, Endpoint: before}, nil, &moved, &moved},
		{"rendered, no endpoint reported yet", &lodiav1alpha1.APIServerStatus{ComponentStatus: reported}, deploymentOf(apiServer, image, 2, rolled), &moved, &moved},
		{"rendered, a first Deployment", nil, deploymentOf(apiServer, image, 2, appsv1.DeploymentStatus{}), &moved, &moved},
		{"nothing rendered over a move", &lodiav1alpha1.APIServerStatus{ComponentStatus: reported, Endpoint: before}, deploymentOf(apiServer, image, 2, rolled), nil, &before},
		{"nothing rendered over a Deployment the pass created", &lodiav1alpha1.APIServerStatus{ComponentStatus: reported, Endpoint: before}, deploymentOf(apiServer, image, 2, appsv1.DeploymentStatus{}), nil, &before},
		{"nothing rendered, the Deployment gone", &lodiav1alpha1.APIServerStatus{ComponentStatus: reported, Endpoint: before}, nil, nil, &before},
		{"nothing rendered, no endpoint reported yet", &lodiav1alpha1.APIServerStatus{ComponentStatus: reported}, deploymentOf(apiServer, image, 2, rolled), nil, &none},
		{"nothing rendered, the Deployment gone before its first roll finished", &lodiav1alpha1.APIServerStatus{ComponentStatus: neverRolled, Endpoint: before}, nil, nil, nil},
		{"rendered, the Deployment gone before its first roll finished", &lodiav1alpha1.APIServerStatus{ComponentStatus: neverRolled, Endpoint: before}, nil, &moved, nil},
		{"nothing reported without a Deployment or a report", nil, nil, &moved, nil},
	} {
		for mode, endpoint := range map[string]lodiav1alpha1.Endpoint{
			"nodePort":     {NodePort: &lodiav1alpha1.NodePortEndpoint{}},
			"loadBalancer": {LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			"gateway":      {Gateway: lodiav1alpha1.GatewayEndpoint{ParentRef: lodiav1alpha1.ParentReference{Name: "shared"}}},
		} {
			t.Run(c.name+" in "+mode+" mode", func(t *testing.T) {
				cp := &lodiav1alpha1.ControlPlane{Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: endpoint}}
				if c.previous != nil {
					cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: *c.previous}
				}
				controlled := map[string]*appsv1.Deployment{}
				if c.deployment != nil {
					controlled[apiServer] = c.deployment
				}
				got, err := (&Reconciler{}).components(t.Context(), cp, controlled, c.rendered, nil, false)
				if err != nil {
					t.Fatal(err)
				}
				var report lodiav1alpha1.APIServerStatus
				if got != nil {
					report = got.APIServer
				}
				want := c.want
				if want != nil && mode != "nodePort" {
					want = &none
				}
				switch {
				case want == nil && report != (lodiav1alpha1.APIServerStatus{}):
					t.Errorf("the API server reports %+v, want no report", report)
				case want != nil && (report.ComponentStatus == (lodiav1alpha1.ComponentStatus{}) || report.Endpoint != *want):
					t.Errorf("the API server reports %+v, want a report with the endpoint %+v", report, *want)
				}
			})
		}
	}
}

func TestWhileAnIssuerStepIsUnderWayTheAPIServersUpdatedCountLeavesOutOlderReplicas(t *testing.T) {
	const image = "registry.k8s.io/kube-apiserver:v1.37.1"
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
				got, err := (&Reconciler{}).components(t.Context(), cp, map[string]*appsv1.Deployment{
					apiServer:         deploymentOf(apiServer, image, 2, c.status),
					controllerManager: deploymentOf(controllerManager, image, 2, c.status),
				}, nil, nil, stepping)
				if err != nil {
					t.Fatal(err)
				}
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
