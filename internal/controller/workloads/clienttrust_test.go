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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/testenv"
)

var (
	began           = time.Now()
	firstReduction  = reductionIn(time.Hour)
	betweenThem     = reductionIn(90 * time.Minute)
	secondReduction = reductionIn(2 * time.Hour)
	thirdReduction  = reductionIn(3 * time.Hour)
)

func reductionIn(d time.Duration) string { return stampOf(began.Add(d)) }

func stampOf(at time.Time) string { return at.UTC().Format(time.RFC3339) }

func stampBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane, at string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		bundle := secretOf(t, cp, lodiav1alpha1.ClientCASecret)
		bundle.Annotations[lodiav1alpha1.RestartTimeAnnotation] = at
		if at == "" {
			delete(bundle.Annotations, lodiav1alpha1.RestartTimeAnnotation)
		}
		return k8s.Update(t.Context(), bundle)
	})
}

func bundleReduction(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	return secretOf(t, cp, lodiav1alpha1.ClientCASecret).Annotations[lodiav1alpha1.RestartTimeAnnotation]
}

func takeBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.ClientCASecret.Name(cp.Name))
}

func restartTimesOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	var got []string
	for _, component := range componentNames {
		value, ok := deployment(t, cp, component).Spec.Template.Annotations[lodiav1alpha1.RestartTimeAnnotation]
		if !ok {
			value = "none"
		}
		got = append(got, value)
	}
	return strings.Join(got, " ")
}

func withTheOthers(t *testing.T, cp *lodiav1alpha1.ControlPlane, apiServer string) string {
	t.Helper()
	return apiServer + " " + secretOf(t, cp, lodiav1alpha1.CABundleSecret).Annotations[lodiav1alpha1.RestartTimeAnnotation] + " none"
}

func reportedReduction(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	if c := get(t, cp).Status.Components; c != nil && c.APIServer.RestartTime != nil {
		return c.APIServer.RestartTime.UTC().Format(time.RFC3339)
	}
	return "none"
}

func eventuallyReduces(t *testing.T, cp *lodiav1alpha1.ControlPlane, at string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got, want := restartTimesOf(t, cp), withTheOthers(t, cp, at); got != want {
			return fmt.Errorf("the templates carry %s, want %s", got, want)
		}
		return nil
	})
}

func eventuallyReported(t *testing.T, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got := reportedReduction(t, cp); got != want {
			return fmt.Errorf("status.components.apiServer.restartTime is %s, want %s", got, want)
		}
		return nil
	})
}

func reducedOnce(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := running(t)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, firstReduction)
	return cp
}

func countingPatches(patched *[]string) client.WithWatch {
	return interceptor.NewClient(unpaused(), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if d, ok := obj.(*appsv1.Deployment); ok {
				*patched = append(*patched, d.Name)
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
}

func TestAReductionOfTheClientCABundlesTrustRollsTheAPIServerAlone(t *testing.T) {
	cp := running(t)
	issued := bundleReduction(t, cp)
	if got, reported := restartTimesOf(t, cp), reportedReduction(t, cp); got != withTheOthers(t, cp, issued) || reported != issued {
		t.Fatalf("a new tenant has templates carrying %s and the report %s, want the time of its bundle, %s", got, reported, issued)
	}
	before := generationsOf(t, cp)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction)
	if after := generationsOf(t, cp); after["kube-controller-manager"] != before["kube-controller-manager"] || after["kube-scheduler"] != before["kube-scheduler"] || after["kube-apiserver"] == before["kube-apiserver"] {
		t.Errorf("a stamp moved the generations from %v to %v, want the API server's alone", before, after)
	}
	if got := reportedReduction(t, cp); got != issued {
		t.Errorf("before the API server rolled the report is %s, want %s", got, issued)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, firstReduction)

	rolled := generationsOf(t, cp)
	stampBundle(t, cp, secondReduction)
	eventuallyReduces(t, cp, secondReduction)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, secondReduction)
	if after := generationsOf(t, cp); after["kube-controller-manager"] != rolled["kube-controller-manager"] || after["kube-scheduler"] != rolled["kube-scheduler"] {
		t.Errorf("a second stamp moved the generations from %v to %v, want the API server's alone", rolled, after)
	}
}

func TestAReductionOfTheClientCABundlesTrustRollsAnAPIServerWhoseFileIsRefused(t *testing.T) {
	cp := withARefusedFile(t)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, firstReduction)
	if err := refusesTheFile(t, cp); err != nil {
		t.Errorf("once the API server has restarted %v", err)
	}
}

func TestAReductionOfTheClientCABundlesTrustRollsAnAPIServerWhoseOwnWriteIsRefused(t *testing.T) {
	cp := running(t)
	issued := bundleReduction(t, cp)
	pause(t, cp)
	refusing := operatorAt(refusingTheAPIServer(t), revision)
	stampBundle(t, cp, firstReduction)
	refusedUntil(t, refusing, cp, func() error { return carry(restartTimesOf(t, cp), withTheOthers(t, cp, firstReduction)) })
	if got := reportedReduction(t, cp); got != issued {
		t.Errorf("before the API server rolled the report is %s, want %s", got, issued)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	refusedUntil(t, refusing, cp, func() error {
		if got := reportedReduction(t, cp); got != firstReduction {
			return fmt.Errorf("once the API server has rolled the report is %s, want %s", got, firstReduction)
		}
		return nil
	})
}

func TestTheReportWaitsForTheLastPodOfAnOlderTemplate(t *testing.T) {
	cp := running(t)
	issued := bundleReduction(t, cp)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction)
	pause(t, cp)
	for name, change := range map[string]func(*appsv1.DeploymentStatus){
		"a terminating pod":          func(s *appsv1.DeploymentStatus) { s.TerminatingReplicas = new(int32(1)) },
		"a pod of an older template": func(s *appsv1.DeploymentStatus) { s.Replicas++ },
		"a template not observed":    func(s *appsv1.DeploymentStatus) { s.ObservedGeneration-- },
		"a replica not available":    func(s *appsv1.DeploymentStatus) { s.AvailableReplicas-- },
	} {
		markAvailable(t, deployment(t, cp, "kube-apiserver"))
		setDeploymentStatus(t, cp, "kube-apiserver", change)
		reconcileThrough(t, cp, unpaused())
		if got := reportedReduction(t, cp); got != issued {
			t.Fatalf("with %s the report is %s, want %s", name, got, issued)
		}
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	reconcileThrough(t, cp, unpaused())
	if got := reportedReduction(t, cp); got != firstReduction {
		t.Errorf("once no pod of an older template is left the report is %s, want %s", got, firstReduction)
	}
}

func TestABundleStampedEarlierRollsNothingBack(t *testing.T) {
	cp := reducedOnce(t)
	before := generationsOf(t, cp)
	stampBundle(t, cp, "2026-12-09T09:00:00Z")
	reconcileNow(t, cp)
	if got := restartTimesOf(t, cp); got != withTheOthers(t, cp, firstReduction) {
		t.Errorf("after a bundle stamped earlier the templates carry %s", got)
	}
	if got := reportedReduction(t, cp); got != firstReduction {
		t.Errorf("after a bundle stamped earlier the report is %s", got)
	}
	if after := generationsOf(t, cp); !maps.Equal(after, before) {
		t.Errorf("a bundle stamped earlier rolled %v to %v", before, after)
	}
}

func TestABundleGoneOrWithoutAStampRollsTheAPIServerPastTheTimeOfAClockAhead(t *testing.T) {
	cp := reducedOnce(t)
	ahead := time.Hour
	for name, change := range map[string]func(){
		"a bundle without a stamp": func() { stampBundle(t, cp, "") },
		"a stamp that is no time":  func() { stampBundle(t, cp, "yesterday") },
		"a bundle gone":            func() { takeBundle(t, cp) },
	} {
		before, next := reductionIn(ahead), reductionIn(ahead+time.Second)
		change()
		eventuallyReduces(t, cp, next)
		reconcileNow(t, cp)
		if got := reportedReduction(t, cp); got != before {
			t.Errorf("after %s the report is %s before the API server has rolled, want %s", name, got, before)
		}
		markAvailable(t, deployment(t, cp, "kube-apiserver"))
		eventuallyReported(t, cp, next)
		ahead += time.Second
	}
}

func TestDuringARollTheTemplateTakesTheLaterOfItsTimeAndTheBundles(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*testing.T, *lodiav1alpha1.ControlPlane)
		want   string
	}{
		"a bundle deleted":                    {takeBundle, reductionIn(2*time.Hour + time.Second)},
		"a bundle stamped after the report":   {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { stampBundle(t, cp, betweenThem) }, secondReduction},
		"a bundle stamped after the template": {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { stampBundle(t, cp, thirdReduction) }, thirdReduction},
	} {
		t.Run(name, func(t *testing.T) {
			cp := reducedOnce(t)
			stampBundle(t, cp, secondReduction)
			eventuallyReduces(t, cp, secondReduction)
			pause(t, cp)
			before := generationsOf(t, cp)
			c.change(t, cp)
			reconcileThrough(t, cp, unpaused())
			if got := restartTimesOf(t, cp); got != withTheOthers(t, cp, c.want) {
				t.Errorf("after %s the templates carry %s, want %s", name, got, c.want)
			}
			if after := generationsOf(t, cp); maps.Equal(after, before) != (c.want == secondReduction) {
				t.Errorf("%s during a roll moved the generations from %v to %v", name, before, after)
			}
			if got := reportedReduction(t, cp); got != firstReduction {
				t.Errorf("after %s the report is %s, want %s until the roll is done", name, got, firstReduction)
			}
		})
	}
}

func TestADeploymentGoneRendersFromTheBundlesTimeAlone(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *lodiav1alpha1.ControlPlane){
		"a bundle stamped before the last template": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { stampBundle(t, cp, secondReduction) },
		"a bundle gone": takeBundle,
	} {
		t.Run(name, func(t *testing.T) {
			cp := reducedOnce(t)
			stampBundle(t, cp, thirdReduction)
			eventuallyReduces(t, cp, thirdReduction)
			pause(t, cp)
			change(t, cp)
			if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-apiserver")); err != nil {
				t.Fatal(err)
			}
			reconcileThrough(t, cp, unpaused())
			if got, want := restartTimesOf(t, cp), bundleReduction(t, cp); got != withTheOthers(t, cp, want) || want == thirdReduction {
				t.Errorf("with %s the API server's Deployment made again carries %s, want the bundle's %s", name, got, want)
			}
		})
	}
}

func TestAHeldTenantWhoseTargetTheRevisionDoesNotRunIsNotPatched(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	setTargetVersion(t, cp, "v1.34.1")
	issued := bundleReduction(t, cp)
	stampBundle(t, cp, firstReduction)
	before := generationsOf(t, cp)
	var patched []string
	passOf(t, operatorAt(countingPatches(&patched), next), cp)
	if len(patched) > 0 {
		t.Errorf("a held pass on a target the revision does not run patched the Deployments %v, want none", patched)
	}
	if after := generationsOf(t, cp); !maps.Equal(after, before) {
		t.Errorf("a held pass on a target the revision does not run rolled %v to %v", before, after)
	}
	if got := reportedReduction(t, cp); got != issued {
		t.Errorf("a held pass that patched nothing reports %s, want %s", got, issued)
	}
}

func TestAHeldTenantRestoredOnceRollsForAReduction(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	for _, component := range componentNames {
		d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-" + component}}
		byHand(t, d, func() { d.Spec.Template.Spec.Containers[0].Image = "registry.example/edited:" + version })
	}
	held := operatorAt(unpaused(), next)
	at := firstRestore.UTC().Format(time.RFC3339)
	recordRestore(t, cp, firstRestore)
	rollsUnder(t, held, cp, at+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	rollsUnder(t, held, cp, at+" "+at+" "+at)
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	passOf(t, held, cp)
	eventuallyComplete(t, cp)
	stampBundle(t, cp, firstReduction)
	passOf(t, held, cp)
	if got := restartTimesOf(t, cp); got != withTheOthers(t, cp, firstReduction) {
		t.Fatalf("a held pass over a reduction left the templates carrying %s", got)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	passOf(t, held, cp)
	eventuallyReported(t, cp, firstReduction)
	if got := rollsOf(t, cp); got != at+" "+at+" "+at {
		t.Errorf("the roll for the reduction left templates carrying the restore's %s, want %s", got, at+" "+at+" "+at)
	}
	expectStamps(t, cp, revision)
}

func TestAFailedWriteOfTheRollIsMadeByTheNextPass(t *testing.T) {
	lost := errors.New("the API server did not answer")
	for name, c := range map[string]struct {
		rev   string
		funcs func(*testing.T, *bool) interceptor.Funcs
	}{
		"the Deployment's apply": {revision, func(t *testing.T, failed *bool) interceptor.Funcs {
			return interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if !*failed && kindOf(t, obj) == "Deployment" && keyOf(t, obj).Name == "dev-kube-apiserver" {
					*failed = true
					return lost
				}
				return c.Apply(ctx, obj, opts...)
			}}
		}},
		"the held tenant's patch": {next, func(_ *testing.T, failed *bool) interceptor.Funcs {
			return interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if !*failed {
					*failed = true
					return lost
				}
				return c.Patch(ctx, obj, patch, opts...)
			}}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t)
			pause(t, cp)
			issued := bundleReduction(t, cp)
			stampBundle(t, cp, firstReduction)
			failed := false
			r := operatorAt(interceptor.NewClient(unpaused(), c.funcs(t, &failed)), c.rev)
			if _, err := reconcile(t, r, cp); !errors.Is(err, lost) {
				t.Fatalf("the pass whose write failed returned %v", err)
			}
			if got := restartTimesOf(t, cp); got != withTheOthers(t, cp, issued) {
				t.Fatalf("a failed write left templates carrying %s", got)
			}
			passOf(t, r, cp)
			if got := restartTimesOf(t, cp); got != withTheOthers(t, cp, firstReduction) {
				t.Errorf("the pass after a failed write left templates carrying %s", got)
			}
			if got := reportedReduction(t, cp); got != issued {
				t.Errorf("before the API server rolled the report is %s, want %s", got, issued)
			}
		})
	}
}
