// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/versions"
)

func anOldAPIServer() map[string]any {
	report := func(version string) map[string]any {
		return map[string]any{"desiredReplicas": int64(2), "readyReplicas": int64(2), "updatedReplicas": int64(2), "version": version}
	}
	return map[string]any{"components": map[string]any{
		"apiServer":         report("v1.33.2"),
		"controllerManager": report("v1.38.1"),
		"scheduler":         report("v1.38.1"),
	}}
}

func upgrade(t *testing.T, cp *lodiav1alpha1.ControlPlane, to string) {
	t.Helper()
	pause(t, cp)
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Version = to })
	setTargetVersion(t, cp, to)
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Paused = nil })
}

func TestTheControllerManagerAndSchedulerFollowTheAPIServerAMinorApart(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Version = "v1.37.4" })
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range componentNames {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	expectVersions(t, cp, "v1.37.4 v1.37.4 v1.37.4")

	upgrade(t, cp, "v1.38.1")
	eventuallyImages(t, cp, "v1.38.1", "kube-apiserver")
	konnectivity := deployment(t, cp, "kube-apiserver").Spec.Template.Spec.InitContainers
	images, _ := versions.For("v1.38.1")
	if i := indexOfContainer(konnectivity, "konnectivity-server"); i < 0 || konnectivity[i].Image != images.KonnectivityServer {
		t.Errorf("the API server's init containers are %+v, want konnectivity-server at the target's minor, %s", konnectivity, images.KonnectivityServer)
	}
	expectImagesAfterAPass(t, cp, "v1.37.4", "kube-controller-manager", "kube-scheduler")

	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	expectVersions(t, cp, "v1.38.1 v1.37.4 v1.37.4")
	eventuallyImages(t, cp, "v1.38.1", "kube-controller-manager", "kube-scheduler")
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	expectVersions(t, cp, "v1.38.1 v1.38.1 v1.38.1")
}

func TestAnOldPodThatNeverEndsHoldsAnUpgradeForTwoMinutesAndNoLonger(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Version = "v1.37.4" })
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range componentNames {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	expectVersions(t, cp, "v1.37.4 v1.37.4 v1.37.4")
	upgrade(t, cp, "v1.38.1")
	eventuallyImages(t, cp, "v1.38.1", "kube-apiserver")

	over := availableBesideAnOldPod(t, cp, "kube-apiserver")
	eventuallyImages(t, cp, "v1.38.1", "kube-controller-manager", "kube-scheduler")
	if left := time.Until(over); left > 0 {
		t.Errorf("the controller manager and the scheduler moved %s before the two minutes were over", left)
	}

	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	over = availableBesideAnOldPod(t, cp, "kube-controller-manager")
	expectVersions(t, cp, "v1.38.1 v1.38.1 v1.38.1")
	if left := time.Until(over); left > 0 {
		t.Errorf("the controller manager's version counted %s before the two minutes were over", left)
	}
}

func availableBesideAnOldPod(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) (over time.Time) {
	t.Helper()
	over = metav1.Now().Rfc3339Copy().Add(6 * time.Second)
	buildertest.Available(t, k8s, client.ObjectKeyFromObject(deployment(t, cp, component)), func(s *appsv1.DeploymentStatus) {
		s.TerminatingReplicas = new(int32(1))
		began := metav1.NewTime(over.Add(-2 * time.Minute))
		s.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, LastUpdateTime: began, LastTransitionTime: began}}
	})
	return over
}

func TestAnUpgradeToAKonnectivityThatReloadsRollsTheAPIServerOnce(t *testing.T) {
	t.Parallel()
	from, _ := versions.Latest("1.36")
	to, _ := versions.Latest("1.37")
	cp := controlPlane(t, loadBalancer(), func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Version = from })
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
	inputsReady(t, cp)
	for _, component := range componentNames {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	expectVersions(t, cp, from+" "+from+" "+from)
	before := deployment(t, cp, "kube-apiserver").Generation

	upgrade(t, cp, to)
	eventuallyImages(t, cp, to, "kube-apiserver")
	expectImagesAfterAPass(t, cp, to, "kube-apiserver")
	upgraded := deployment(t, cp, "kube-apiserver")
	expectFlags(t, initContainer(t, upgraded.Spec.Template.Spec, "konnectivity-server").Command, "--enable-tls-certificate-reload=true")
	if upgraded.Generation != before+1 {
		t.Errorf("the API server's Deployment went from generation %d to %d, want one step", before, upgraded.Generation)
	}
}

func indexOfContainer(containers []corev1.Container, name string) int {
	for i := range containers {
		if containers[i].Name == name {
			return i
		}
	}
	return -1
}

func outsideTheTable(t *testing.T) (cp *lodiav1alpha1.ControlPlane, served int64) {
	t.Helper()
	cp = highlyAvailable(t)
	for _, component := range componentNames {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	expectVersions(t, cp, "v1.38.1 v1.38.1 v1.38.1")
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	served = get(t, cp).Generation
	pause(t, cp)
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Version = "v1.38.2" })
	applyStatus(t, cp, "test/components", anOldAPIServer())
	return cp, served
}

func TestAReportOutsideTheTableRollsOnlyTheAPIServer(t *testing.T) {
	t.Parallel()
	cp, served := outsideTheTable(t)
	before := resourceVersions(t, cp.Namespace, &appsv1.DeploymentList{})
	budget := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-kube-apiserver"}}
	if err := k8s.Delete(t.Context(), budget); err != nil {
		t.Fatal(err)
	}

	r := operatorAt(unpaused(), revision)
	passOf(t, r, cp)
	if err := expectAt(cp, served, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready"); err != nil {
		t.Error(err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(budget), budget); err != nil {
		t.Errorf("the PodDisruptionBudget is not written back on this path: %v", err)
	}
	after := resourceVersions(t, cp.Namespace, &appsv1.DeploymentList{})
	for _, component := range []string{"kube-controller-manager", "kube-scheduler"} {
		name := cp.Name + "-" + component
		if before[name] != after[name] {
			t.Errorf("the pass wrote Deployment %s: resourceVersion %s, then %s", name, before[name], after[name])
		}
	}
	if err := imagesAt(t, cp, "v1.38.2", []string{"kube-apiserver"}); err != nil {
		t.Errorf("the render that moves the report: %v", err)
	}

	if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-scheduler")); err != nil {
		t.Fatal(err)
	}
	passOf(t, r, cp)
	if err := expectAt(cp, get(t, cp).Generation, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, "status.components.apiServer.version v1.33.2 is not a version Lodia runs"); err != nil {
		t.Errorf("without a scheduler, which the pass leaves alone: %v", err)
	}

	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	passOf(t, r, cp)
	expectVersions(t, cp, "v1.38.2 v1.38.1 v1.38.1")
	passOf(t, r, cp)
	if err := imagesAt(t, cp, "v1.38.2", componentNames); err != nil {
		t.Errorf("once the report is in the table: %v", err)
	}
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	passOf(t, r, cp)
	if err := expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
		t.Error(err)
	}
}

func TestARefusalOutranksAReportOutsideTheTable(t *testing.T) {
	t.Parallel()
	t.Run("another owner keeps the API server's Deployment", func(t *testing.T) {
		cp, _ := outsideTheTable(t)
		held := deployment(t, cp, "kube-apiserver")
		held.OwnerReferences[0].UID = types.UID("8f0c6f2e-0d6e-4f4e-9e44-0d6a7c1b5a21")
		if err := k8s.Update(t.Context(), held); err != nil {
			t.Fatal(err)
		}
		passOf(t, operatorAt(unpaused(), revision), cp)
		if err := expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere); err != nil {
			t.Error(err)
		}
		if err := imagesAt(t, cp, "v1.38.1", componentNames); err != nil {
			t.Error(err)
		}
	})

	t.Run("the API server refuses its Deployment", func(t *testing.T) {
		cp, served := outsideTheTable(t)
		refusing := refusingApplies(t, unpaused(), "Deployment", appsv1.Resource("deployments"), "dev-kube-apiserver")
		if err := heldPass(t, operatorAt(refusing, revision), cp); !apierrors.IsForbidden(err) {
			t.Fatalf("the pass returned %v, want the refusal for the backoff", err)
		}
		if err := expectAt(cp, served, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+refusedAs("Deployment", "dev-kube-apiserver", "deployments.apps")); err != nil {
			t.Error(err)
		}
	})

	t.Run("the API server refused the scheduler's Deployment, which the pass leaves alone", func(t *testing.T) {
		cp := running(t)
		served := get(t, cp).Generation
		pause(t, cp)
		r := operatorAt(refusingApplies(t, unpaused(), "Deployment", appsv1.Resource("deployments"), "dev-kube-scheduler"), revision)
		if err := heldPass(t, r, cp); !apierrors.IsForbidden(err) {
			t.Fatalf("the pass returned %v, want the refusal for the backoff", err)
		}
		applyStatus(t, cp, "test/components", anOldAPIServer())
		passOf(t, r, cp)
		if err := expectAt(cp, served, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+refusedAs("Deployment", "dev-kube-scheduler", "deployments.apps")); err != nil {
			t.Error(err)
		}
	})
}
