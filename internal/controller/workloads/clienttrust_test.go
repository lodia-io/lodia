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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	firstReduction  = "2026-12-09T10:00:00Z"
	secondReduction = "2026-12-09T11:00:00Z"
)

func stampBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane, at string) {
	t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.ClientCASecret.Name(cp.Name), Namespace: cp.Namespace}}
	err := k8s.Get(t.Context(), client.ObjectKeyFromObject(secret), secret)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	secret.Labels = map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	secret.Annotations = map[string]string{lodiav1alpha1.ClientTrustReductionTimeAnnotation: at}
	if at == "" {
		secret.Annotations = nil
	}
	if err == nil {
		err = k8s.Update(t.Context(), secret)
	} else {
		err = k8s.Create(t.Context(), secret)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func reductionsOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	var got []string
	for _, component := range componentNames {
		value, ok := deployment(t, cp, component).Spec.Template.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation]
		if !ok {
			value = "none"
		}
		got = append(got, value)
	}
	return strings.Join(got, " ")
}

func reportedReduction(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	if c := get(t, cp).Status.Components; c != nil && c.APIServer.ClientTrustReductionTime != nil {
		return c.APIServer.ClientTrustReductionTime.UTC().Format(time.RFC3339)
	}
	return "none"
}

func eventuallyReduces(t *testing.T, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got := reductionsOf(t, cp); got != want {
			return fmt.Errorf("the templates carry %s, want %s", got, want)
		}
		return nil
	})
}

func eventuallyReported(t *testing.T, cp *lodiav1alpha1.ControlPlane, want string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got := reportedReduction(t, cp); got != want {
			return fmt.Errorf("status.components.apiServer.clientTrustReductionTime is %s, want %s", got, want)
		}
		return nil
	})
}

func reducedOnce(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := running(t)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction+" none none")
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
	if got := reductionsOf(t, cp); got != "none none none" {
		t.Fatalf("a tenant without a bundle has templates carrying %s, want none", got)
	}
	before := generationsOf(t, cp)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction+" none none")
	if after := generationsOf(t, cp); after["kube-controller-manager"] != before["kube-controller-manager"] || after["kube-scheduler"] != before["kube-scheduler"] || after["kube-apiserver"] == before["kube-apiserver"] {
		t.Errorf("a stamp moved the generations from %v to %v, want the API server's alone", before, after)
	}
	if got := reportedReduction(t, cp); got != "none" {
		t.Errorf("before the API server rolled the report is %s", got)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, firstReduction)

	rolled := generationsOf(t, cp)
	stampBundle(t, cp, secondReduction)
	eventuallyReduces(t, cp, secondReduction+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, secondReduction)
	if after := generationsOf(t, cp); after["kube-controller-manager"] != rolled["kube-controller-manager"] || after["kube-scheduler"] != rolled["kube-scheduler"] {
		t.Errorf("a second stamp moved the generations from %v to %v, want the API server's alone", rolled, after)
	}
}

func TestTheReportWaitsForTheLastPodOfAnOlderTemplate(t *testing.T) {
	cp := running(t)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction+" none none")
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
		if got := reportedReduction(t, cp); got != "none" {
			t.Fatalf("with %s the report is %s, want none", name, got)
		}
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	reconcileThrough(t, cp, unpaused())
	if got := reportedReduction(t, cp); got != firstReduction {
		t.Errorf("once no pod of an older template is left the report is %s, want %s", got, firstReduction)
	}
}

func TestABundleGoneOrWithoutAStampOrStampedEarlierRollsNothingBack(t *testing.T) {
	cp := reducedOnce(t)
	before := generationsOf(t, cp)
	for name, change := range map[string]func(){
		"a bundle without a stamp": func() { stampBundle(t, cp, "") },
		"a bundle stamped earlier": func() { stampBundle(t, cp, "2026-12-09T09:00:00Z") },
		"a stamp that is no time":  func() { stampBundle(t, cp, "yesterday") },
		"a bundle gone": func() {
			if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.ClientCASecret.Name(cp.Name), Namespace: cp.Namespace}}); err != nil {
				t.Fatal(err)
			}
		},
	} {
		change()
		reconcileNow(t, cp)
		if got := reductionsOf(t, cp); got != firstReduction+" none none" {
			t.Errorf("after %s the templates carry %s", name, got)
		}
		if got := reportedReduction(t, cp); got != firstReduction {
			t.Errorf("after %s the report is %s", name, got)
		}
		if after := generationsOf(t, cp); !maps.Equal(after, before) {
			t.Errorf("%s rolled %v to %v", name, before, after)
		}
	}
}

func TestACacheBehindTheBundleAndAFinishedRollRollsNothingBack(t *testing.T) {
	cp := reducedOnce(t)
	stale := deployment(t, cp, "kube-apiserver")
	stampBundle(t, cp, secondReduction)
	eventuallyReduces(t, cp, secondReduction+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, secondReduction)
	pause(t, cp)
	before := generationsOf(t, cp)
	reconcileThrough(t, cp, unpaused(func(key client.ObjectKey, obj client.Object) {
		switch o := obj.(type) {
		case *metav1.PartialObjectMetadata:
			if key.Name == lodiav1alpha1.ClientCASecret.Name(cp.Name) {
				o.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation] = firstReduction
			}
		case *appsv1.Deployment:
			if key.Name == stale.Name {
				stale.DeepCopyInto(o)
			}
		}
	}))
	if got := reportedReduction(t, cp); got != secondReduction {
		t.Errorf("a pass on a cache behind the bundle and the roll reports %s, want %s", got, secondReduction)
	}
	if after := generationsOf(t, cp); !maps.Equal(after, before) {
		t.Errorf("a pass on a cache behind the bundle and the roll rolled %v to %v", before, after)
	}
}

func TestABundleLostOrReadBehindDuringARollMovesNoTemplateBack(t *testing.T) {
	for name, pass := range map[string]func(*testing.T, *lodiav1alpha1.ControlPlane){
		"a bundle deleted, then written again": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.ClientCASecret.Name(cp.Name), Namespace: cp.Namespace}}); err != nil {
				t.Fatal(err)
			}
			reconcileThrough(t, cp, unpaused())
			if got := reductionsOf(t, cp); got != secondReduction+" none none" {
				t.Errorf("a pass without the bundle left templates carrying %s", got)
			}
			stampBundle(t, cp, secondReduction)
			reconcileThrough(t, cp, unpaused())
		},
		"a cache behind the stamp": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			reconcileThrough(t, cp, unpaused(func(key client.ObjectKey, obj client.Object) {
				if o, ok := obj.(*metav1.PartialObjectMetadata); ok && key.Name == lodiav1alpha1.ClientCASecret.Name(cp.Name) {
					o.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation] = firstReduction
				}
			}))
		},
	} {
		t.Run(name, func(t *testing.T) {
			cp := reducedOnce(t)
			stampBundle(t, cp, secondReduction)
			eventuallyReduces(t, cp, secondReduction+" none none")
			pause(t, cp)
			before := generationsOf(t, cp)
			pass(t, cp)
			if got := reductionsOf(t, cp); got != secondReduction+" none none" {
				t.Errorf("after %s the templates carry %s", name, got)
			}
			if after := generationsOf(t, cp); !maps.Equal(after, before) {
				t.Errorf("%s during a roll moved the generations from %v to %v", name, before, after)
			}
			if got := reportedReduction(t, cp); got != firstReduction {
				t.Errorf("after %s the report is %s, want %s until the roll is done", name, got, firstReduction)
			}
		})
	}
}

func TestADeploymentGoneRendersFromTheStampAndTheReportAlone(t *testing.T) {
	const thirdReduction = "2026-12-09T12:00:00Z"
	for name, c := range map[string]struct{ bundle, want string }{
		"a bundle stamped after the report": {secondReduction, secondReduction},
		"a bundle gone":                     {"", firstReduction},
	} {
		t.Run(name, func(t *testing.T) {
			cp := reducedOnce(t)
			stampBundle(t, cp, thirdReduction)
			eventuallyReduces(t, cp, thirdReduction+" none none")
			pause(t, cp)
			if c.bundle == "" {
				if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.ClientCASecret.Name(cp.Name), Namespace: cp.Namespace}}); err != nil {
					t.Fatal(err)
				}
			} else {
				stampBundle(t, cp, c.bundle)
			}
			if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-apiserver")); err != nil {
				t.Fatal(err)
			}
			reconcileThrough(t, cp, unpaused())
			if got := reductionsOf(t, cp); got != c.want+" none none" {
				t.Errorf("with %s the API server's Deployment made again carries %s, want %s", name, got, c.want)
			}
		})
	}
}

func TestAHeldTenantRollsForAReductionByAPatchOfTheAnnotationAlone(t *testing.T) {
	cp := running(t)
	grant(t, cp, previous)
	stored := map[string]corev1.PodTemplateSpec{}
	for _, component := range componentNames {
		d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-" + component}}
		byHand(t, d, func() {
			d.Annotations[lodiav1alpha1.OperatorRevisionAnnotation] = previous
			d.Spec.Template.Annotations["lodia.io/restart-hash"] = "edited"
			d.Spec.Template.Spec.Containers[0].Image = "registry.example/edited:" + version
		})
		stored[component] = d.Spec.Template
	}
	settle(t, cp)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, firstReduction)
	for component, template := range templatesOf(t, cp) {
		delete(template.Annotations, lodiav1alpha1.ClientTrustReductionTimeAnnotation)
		if !equality.Semantic.DeepEqual(template, stored[component]) {
			t.Errorf("the held pass changed the pod template of %s beyond %s", component, lodiav1alpha1.ClientTrustReductionTimeAnnotation)
		}
	}
	expectStamps(t, cp, previous)
	pause(t, cp)
	var patched []string
	passOf(t, operatorAt(countingPatches(&patched), revision), cp)
	if len(patched) > 0 {
		t.Errorf("a held pass after the roll patched the Deployments %v, want none", patched)
	}
}

func TestAHeldTenantWhoseTargetTheRevisionDoesNotRunIsNotPatched(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	setTargetAt(t, cp, "v1.34.1", previous)
	stampBundle(t, cp, firstReduction)
	before := generationsOf(t, cp)
	var patched []string
	passOf(t, operatorAt(countingPatches(&patched), revision), cp)
	if len(patched) > 0 {
		t.Errorf("a held pass on a target the revision does not run patched the Deployments %v, want none", patched)
	}
	if after := generationsOf(t, cp); !maps.Equal(after, before) {
		t.Errorf("a held pass on a target the revision does not run rolled %v to %v", before, after)
	}
	if got := reportedReduction(t, cp); got != "none" {
		t.Errorf("a held pass that patched nothing reports %s, want none", got)
	}
}

func TestAHeldTenantRestoredOnceRollsForAReduction(t *testing.T) {
	cp := running(t)
	grant(t, cp, previous)
	for _, component := range componentNames {
		d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-" + component}}
		byHand(t, d, func() {
			d.Annotations[lodiav1alpha1.OperatorRevisionAnnotation] = previous
			d.Spec.Template.Spec.Containers[0].Image = "registry.example/edited:" + version
		})
	}
	settle(t, cp)
	at := firstRestore.UTC().Format(time.RFC3339)
	recordRestore(t, cp, firstRestore)
	eventuallyRolls(t, cp, at+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyRolls(t, cp, at+" "+at+" "+at)
	markAvailable(t, deployment(t, cp, "kube-controller-manager"))
	markAvailable(t, deployment(t, cp, "kube-scheduler"))
	eventuallyRolled(t, cp, at+" "+at+" "+at)
	stampBundle(t, cp, firstReduction)
	eventuallyReduces(t, cp, firstReduction+" none none")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	eventuallyReported(t, cp, firstReduction)
	if got := rollsOf(t, cp); got != at+" "+at+" "+at {
		t.Errorf("the roll for the reduction left templates carrying the restore's %s, want %s", got, at+" "+at+" "+at)
	}
	expectStamps(t, cp, previous)
}

func TestAFailedWriteOfTheRollIsMadeByTheNextPass(t *testing.T) {
	lost := errors.New("the API server did not answer")
	for name, c := range map[string]struct {
		held  bool
		funcs func(*testing.T, *bool) interceptor.Funcs
	}{
		"the Deployment's apply": {false, func(t *testing.T, failed *bool) interceptor.Funcs {
			return interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if !*failed && kindOf(t, obj) == "Deployment" && keyOf(t, obj).Name == "dev-kube-apiserver" {
					*failed = true
					return lost
				}
				return c.Apply(ctx, obj, opts...)
			}}
		}},
		"the held tenant's patch": {true, func(_ *testing.T, failed *bool) interceptor.Funcs {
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
			if c.held {
				grant(t, cp, previous)
			}
			stampBundle(t, cp, firstReduction)
			failed := false
			r := operatorAt(interceptor.NewClient(unpaused(), c.funcs(t, &failed)), revision)
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !errors.Is(err, lost) {
				t.Fatalf("the pass whose write failed returned %v", err)
			}
			if got := reductionsOf(t, cp); got != "none none none" {
				t.Fatalf("a failed write left templates carrying %s", got)
			}
			passOf(t, r, cp)
			if got := reductionsOf(t, cp); got != firstReduction+" none none" {
				t.Errorf("the pass after a failed write left templates carrying %s", got)
			}
			if got := reportedReduction(t, cp); got != "none" {
				t.Errorf("before the API server rolled the report is %s", got)
			}
		})
	}
}
