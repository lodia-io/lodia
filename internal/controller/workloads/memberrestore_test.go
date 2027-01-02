// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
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

func eventuallyComplete(t *testing.T, cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.MemberRestoreStatus {
	t.Helper()
	var record lodiav1alpha1.MemberRestoreStatus
	testenv.Eventually(t, func() error {
		if record = get(t, cp).Status.MemberRestore; record.CompletionTime == nil {
			return errors.New("status.memberRestore has no completionTime")
		}
		return nil
	})
	return record
}

func TestARestoredMemberRollsTheAPIServerThenTheControllerManagerAndTheSchedulerOnce(t *testing.T) {
	t.Parallel()
	cp := running(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Version: "v0.37.2"}}
	})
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
	eventuallyRolls(t, cp, at+" "+at+" "+at)
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	complete := eventuallyComplete(t, cp)

	rolled := generationsOf(t, cp)
	reconcileNow(t, cp)
	if after := generationsOf(t, cp); !maps.Equal(after, rolled) {
		t.Errorf("a restarted reconciler rolled %v to %v", rolled, after)
	}
	buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.KonnectivityServerSecret.Name(cp.Name))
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
	if got := get(t, cp).Status.MemberRestore; !equality.Semantic.DeepEqual(got, complete) {
		t.Errorf("after a later rollout of the API server status.memberRestore is %+v, want %+v", got, complete)
	}
}

func TestAfterARestoreAnOldAPIServerThatNeverEndsHoldsTheOthersForTwoMinutesAndNoLonger(t *testing.T) {
	t.Parallel()
	cp := running(t)
	at := firstRestore.UTC().Format(time.RFC3339)
	recordRestore(t, cp, firstRestore)
	eventuallyRolls(t, cp, at+" none none")
	over := availableBesideAnOldPod(t, cp, "kube-apiserver")
	eventuallyRolls(t, cp, at+" "+at+" "+at)
	if left := time.Until(over); left > 0 {
		t.Errorf("the controller manager and the scheduler restarted %s before the two minutes were over", left)
	}
}

func TestARestoredMemberRollsAnAPIServerWhoseFileIsRefused(t *testing.T) {
	t.Parallel()
	cp := withARefusedFile(t)
	at := firstRestore.UTC().Format(time.RFC3339)
	recordRestore(t, cp, firstRestore)
	eventuallyRolls(t, cp, at+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyRolls(t, cp, at+" "+at+" "+at)
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	eventuallyComplete(t, cp)
	if err := refusesTheFile(t, cp); err != nil {
		t.Errorf("once all of it has restarted %v", err)
	}
}

func TestARestoredMemberRollsAnAPIServerWhoseOwnWriteIsRefused(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	refusing := operatorAt(refusingTheAPIServer(t), revision)
	at := firstRestore.UTC().Format(time.RFC3339)
	recordRestore(t, cp, firstRestore)
	refusedUntil(t, refusing, cp, func() error { return carry(rollsOf(t, cp), at+" none none") })
	refusedUntil(t, refusing, cp, func() error { return nil })
	if err := carry(rollsOf(t, cp), at+" none none"); err != nil {
		t.Fatalf("before the API server has rolled %v", err)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	refusedUntil(t, refusing, cp, func() error { return carry(rollsOf(t, cp), at+" "+at+" "+at) })
	if record := get(t, cp).Status.MemberRestore; record.CompletionTime != nil {
		t.Errorf("before every component has rolled status.memberRestore is %+v, want no completionTime", record)
	}
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	refusedUntil(t, refusing, cp, func() error {
		if record := get(t, cp).Status.MemberRestore; record.CompletionTime == nil {
			return fmt.Errorf("status.memberRestore is %+v, want a completionTime", record)
		}
		return nil
	})
	if c := condition(t, cp); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || !strings.Contains(c.Message, "Deployment dev-kube-apiserver") {
		t.Errorf("APIServerReady is %+v, want True with the refusal of the API server's Deployment", c)
	}
}

func carry(got, want string) error {
	if got != want {
		return fmt.Errorf("the templates carry %s, want %s", got, want)
	}
	return nil
}

func refusingTheAPIServer(t *testing.T) client.WithWatch {
	return interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "Deployment" && keyOf(t, obj).Name == "dev-kube-apiserver" {
			return apierrors.NewForbidden(appsv1.Resource("deployments"), "dev-kube-apiserver", errors.New("denied by a policy"))
		}
		return c.Apply(ctx, obj, opts...)
	}})
}

func refusedUntil(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane, holds func() error) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if _, err := reconcile(t, b, cp); !apistatus.Refused(err) {
			return fmt.Errorf("a pass whose Deployment is refused returned %w", err)
		}
		return holds()
	})
}

func TestAHeldTenantRollsForARestoredMemberByAPatchOfTheAnnotationAlone(t *testing.T) {
	t.Parallel()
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
	eventuallyComplete(t, cp)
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
	t.Parallel()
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
