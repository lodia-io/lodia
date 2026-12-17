// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/testenv"
)

var componentNames = []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"}

func highlyAvailable(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
	})
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	return cp
}

func expectVersions(t *testing.T, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got := reported(get(t, cp).Status.Components); got != want {
			return fmt.Errorf("status.components reports the versions %s, want %s", got, want)
		}
		return nil
	})
}

func reported(c *lodiav1alpha1.ComponentsStatus) string {
	if c == nil {
		return "absent"
	}
	var got []string
	for _, s := range []lodiav1alpha1.ComponentStatus{c.APIServer.ComponentStatus, c.ControllerManager, c.Scheduler} {
		switch {
		case s == (lodiav1alpha1.ComponentStatus{}):
			got = append(got, "absent")
		case s.Version == "":
			got = append(got, "none")
		default:
			got = append(got, s.Version)
		}
	}
	return strings.Join(got, " ")
}

func setTargetVersion(t *testing.T, cp *lodiav1alpha1.ControlPlane, to string) {
	t.Helper()
	setTargetAt(t, cp, to, revision)
}

func eventuallyImages(t *testing.T, cp *lodiav1alpha1.ControlPlane, tag string, components ...string) {
	t.Helper()
	if len(components) == 0 {
		components = componentNames
	}
	testenv.Eventually(t, func() error { return imagesAt(t, cp, tag, components) })
}

func expectImagesAfterAPass(t *testing.T, cp *lodiav1alpha1.ControlPlane, tag string, components ...string) {
	t.Helper()
	reconcileNow(t, cp)
	if err := imagesAt(t, cp, tag, components); err != nil {
		t.Error(err)
	}
}

func imagesAt(t *testing.T, cp *lodiav1alpha1.ControlPlane, tag string, components []string) error {
	t.Helper()
	for _, component := range components {
		for _, c := range deployment(t, cp, component).Spec.Template.Spec.Containers {
			if c.Name == component && !strings.HasSuffix(c.Image, ":"+tag) {
				return fmt.Errorf("%s runs %s, want the tag %s", component, c.Image, tag)
			}
		}
	}
	return nil
}

func pause(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Paused = new(true) })
	generation := get(t, cp).Generation
	testenv.Eventually(t, func() error {
		if read := managerReads.pausedAt(client.ObjectKeyFromObject(cp)); read < generation {
			return fmt.Errorf("the suite's manager has read the ControlPlane paused at generation %d, want %d", read, generation)
		}
		return nil
	})
}

func appliedStatus(t *testing.T, cp *lodiav1alpha1.ControlPlane, c client.WithWatch) lodiav1alpha1.ControlPlaneStatus {
	t.Helper()
	var applied *lodiav1alpha1.ControlPlane
	reconcileThrough(t, cp, interceptor.NewClient(c, interceptor.Funcs{
		SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
			applied = decoded(t, obj)
			return nil
		},
	}))
	if applied == nil {
		t.Fatal("the pass applied no status")
	}
	return applied.Status
}

func TestAComponentReportsTheVersionOfItsImageOnceEveryReplicaRunsIt(t *testing.T) {
	cp := highlyAvailable(t)
	for _, component := range componentNames {
		eventuallyDeployment(t, cp, component)
	}
	expectVersions(t, cp, "none none none")

	for _, component := range componentNames {
		markAvailable(t, deployment(t, cp, component))
	}
	expectVersions(t, cp, "v1.38.1 v1.38.1 v1.38.1")
	expectComponents(t, cp, "2/2/2 2/2/2 2/2/2")

	setTargetVersion(t, cp, "v1.38.2")
	eventuallyImages(t, cp, "v1.38.2", "kube-apiserver")
	expectImagesAfterAPass(t, cp, "v1.38.1", "kube-controller-manager", "kube-scheduler")
	expectComponents(t, cp, "2/2/absent 2/2/2 2/2/2")
	expectVersions(t, cp, "v1.38.1 v1.38.1 v1.38.1")

	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) {
		*s = appsv1.DeploymentStatus{ObservedGeneration: deployment(t, cp, "kube-apiserver").Generation, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 2, AvailableReplicas: 2}
	})
	expectComponents(t, cp, "2/2/1 2/2/2 2/2/2")
	expectVersions(t, cp, "v1.38.1 v1.38.1 v1.38.1")
	expectImagesAfterAPass(t, cp, "v1.38.1", "kube-controller-manager", "kube-scheduler")

	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	expectVersions(t, cp, "v1.38.2 v1.38.1 v1.38.1")
	eventuallyImages(t, cp, "v1.38.2", "kube-controller-manager", "kube-scheduler")
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	expectVersions(t, cp, "v1.38.2 v1.38.2 v1.38.2")
}

func TestAGatewayPassReadsTheControlPlaneLiveOnce(t *testing.T) {
	cp := gatewayRunning(t)
	var live atomic.Int32
	counting := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				live.Add(1)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r := &workloads.Reconciler{Client: k8s, Reader: counting, SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Network: network, Resources: resources, Revision: revision}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	if n := live.Load(); n != 1 {
		t.Errorf("the pass read the ControlPlane live %d times, want once for the endpoint, RoutesReady and the components", n)
	}
}
