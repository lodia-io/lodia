// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/testenv"
)

var firstRestore = metav1.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)

func recordRestore(t *testing.T, cp *lodiav1alpha1.ControlPlane, detectionTime metav1.Time) {
	t.Helper()
	applyStatus(t, cp, "test/memberRestore", map[string]any{"memberRestore": map[string]any{
		"member": "dev-etcd-0", "detectionTime": detectionTime.UTC().Format(time.RFC3339), "from": string(lodiav1alpha1.MemberRestoreFromSnapshots),
	}})
}

func rollsOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	var got []string
	for _, component := range componentNames {
		value, ok := deployment(t, cp, component).Spec.Template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation]
		if !ok {
			value = "none"
		}
		got = append(got, value)
	}
	return strings.Join(got, " ")
}

func rolledFor(c *lodiav1alpha1.ComponentsStatus) string {
	var got []string
	for _, s := range []lodiav1alpha1.ComponentStatus{c.APIServer.ComponentStatus, c.ControllerManager, c.Scheduler} {
		if s == (lodiav1alpha1.ComponentStatus{}) || s.MemberRestoreDetectionTime == nil {
			got = append(got, "none")
		} else {
			got = append(got, s.MemberRestoreDetectionTime.UTC().Format(time.RFC3339))
		}
	}
	return strings.Join(got, " ")
}

func eventuallyRolls(t *testing.T, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got := rollsOf(t, cp); got != want {
			return fmt.Errorf("the templates carry %s, want %s", got, want)
		}
		return nil
	})
}

func rollsUnder(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		passOf(t, b, cp)
		if got := rollsOf(t, cp); got != want {
			return fmt.Errorf("the templates carry %s, want %s", got, want)
		}
		return nil
	})
}

func eventuallyRolled(t *testing.T, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got := rolledFor(get(t, cp).Status.Components); got != want {
			return fmt.Errorf("status.components reports the rolls for %s, want %s", got, want)
		}
		return nil
	})
}

func TestARestoredMemberRollsTheAPIServerThenTheControllerManagerAndTheSchedulerOnce(t *testing.T) {
	cp := running(t)
	if got := rollsOf(t, cp); got != "none none none" {
		t.Fatalf("a tenant without a record has templates carrying %s, want none", got)
	}
	at := firstRestore.UTC().Format(time.RFC3339)
	before := generationsOf(t, cp)
	recordRestore(t, cp, firstRestore)
	eventuallyRolls(t, cp, at+" none none")
	reconcileNow(t, cp)
	if got := rollsOf(t, cp); got != at+" none none" {
		t.Fatalf("before the API server has rolled the templates carry %s, want the API server's alone", got)
	}
	if after := generationsOf(t, cp); after["kube-controller-manager"] != before["kube-controller-manager"] || after["kube-scheduler"] != before["kube-scheduler"] {
		t.Fatalf("the controller manager and the scheduler moved from %v to %v before the API server rolled", before, after)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyRolled(t, cp, at+" none none")
	eventuallyRolls(t, cp, at+" "+at+" "+at)
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	eventuallyRolled(t, cp, at+" "+at+" "+at)

	rolled := generationsOf(t, cp)
	reconcileNow(t, cp)
	if after := generationsOf(t, cp); !maps.Equal(after, rolled) {
		t.Errorf("a restarted reconciler rolled %v to %v", rolled, after)
	}
	setSecret(t, cp, lodiav1alpha1.EtcdCASecret, "two")
	testenv.Eventually(t, func() error {
		if g := deployment(t, cp, "kube-apiserver").Generation; g == rolled["kube-apiserver"] {
			return fmt.Errorf("the API server is at generation %d still", g)
		}
		return nil
	})
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	reconcileNow(t, cp)
	if after := generationsOf(t, cp); after["kube-controller-manager"] != rolled["kube-controller-manager"] || after["kube-scheduler"] != rolled["kube-scheduler"] {
		t.Errorf("a later rollout of the API server rolled the controller manager and the scheduler: %v, then %v", rolled, after)
	}
	if got := rolledFor(get(t, cp).Status.Components); got != at+" "+at+" "+at {
		t.Errorf("after a later rollout of the API server the reports are %s", got)
	}
}

func TestAHeldTenantRollsForARestoredMemberByAPatchOfTheAnnotationAlone(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	for _, component := range componentNames {
		d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-" + component}}
		byHand(t, d, func() { d.Spec.Template.Spec.Containers[0].Image = "registry.example/edited:" + version })
	}
	held := operatorAt(unpaused(), next)
	stored := templatesOf(t, cp)
	at := firstRestore.UTC().Format(time.RFC3339)
	recordRestore(t, cp, firstRestore)
	rollsUnder(t, held, cp, at+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	rollsUnder(t, held, cp, at+" "+at+" "+at)
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	passOf(t, held, cp)
	eventuallyRolled(t, cp, at+" "+at+" "+at)
	for component, template := range templatesOf(t, cp) {
		delete(template.Annotations, lodiav1alpha1.MemberRestoreDetectionTimeAnnotation)
		if !equality.Semantic.DeepEqual(template, stored[component]) {
			t.Errorf("the held pass changed the pod template of %s beyond %s", component, lodiav1alpha1.MemberRestoreDetectionTimeAnnotation)
		}
	}
	expectStamps(t, cp, revision)
	var patched []string
	passOf(t, operatorAt(countingPatches(&patched), next), cp)
	if len(patched) > 0 {
		t.Errorf("a held pass after the repair landed patched the Deployments %v, want none", patched)
	}
}

func TestAHeldTenantWhoseAPIServerReportsAMinorTheRevisionDoesNotRunRollsTheAPIServerAlone(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	const report = "v1.33.2"
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-kube-apiserver"}}
	byHand(t, d, func() { d.Spec.Template.Spec.Containers[0].Image = "registry.k8s.io/kube-apiserver:" + report })
	reported := func(_ client.ObjectKey, obj client.Object) {
		if cached, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
			cached.Status.Components.APIServer.Version = report
		}
	}
	recordRestore(t, cp, firstRestore)
	pass := func() {
		t.Helper()
		passOf(t, operatorAt(unpaused(reported), next), cp)
	}
	at := firstRestore.UTC().Format(time.RFC3339)
	pass()
	if got := rollsOf(t, cp); got != at+" none none" {
		t.Fatalf("the held pass left the templates carrying %s, want the API server's alone", got)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	pass()
	pass()
	if got := rollsOf(t, cp); got != at+" none none" {
		t.Errorf("once the API server rolled the templates carry %s, want the API server's alone", got)
	}
}
