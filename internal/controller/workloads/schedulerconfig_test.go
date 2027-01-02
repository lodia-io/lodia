// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/schedulerconfig"
	"go.lodia.io/lodia/internal/testenv"
)

const anotherFile = `{"apiVersion":"kubescheduler.config.k8s.io/v1","kind":"KubeSchedulerConfiguration","clientConnection":{"kubeconfig":"/etc/lodia/kubeconfig/kubeconfig"},"percentageOfNodesToScore":50}`

func schedulerFile(cp *lodiav1alpha1.ControlPlane) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-scheduler-config"}}
}

func storedByHand(t *testing.T, cp *lodiav1alpha1.ControlPlane) *corev1.ConfigMap {
	t.Helper()
	file := schedulerFile(cp)
	byHand(t, file, func() { file.Data["scheduler-config.json"] = anotherFile })
	return file
}

func unchanged(t *testing.T, file *corev1.ConfigMap, what string) {
	t.Helper()
	fresh := &corev1.ConfigMap{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(file), fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.ResourceVersion != file.ResourceVersion {
		t.Errorf("%s wrote the stored scheduler file: resourceVersion %s, then %s, holding\n%s", what, file.ResourceVersion, fresh.ResourceVersion, fresh.Data["scheduler-config.json"])
	}
}

func TestAHeldPassCreatesTheSchedulerOnTheStoredFileWhichTheGrantRolls(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		strip func(*corev1.ConfigMap)
	}{
		{"with its owner", func(*corev1.ConfigMap) {}},
		{"without an owner", func(file *corev1.ConfigMap) { file.OwnerReferences = nil }},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := running(t)
			stored := hashes(t, cp)["kube-scheduler"]
			pause(t, cp)
			update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
				s.Scheduler = &lodiav1alpha1.Scheduler{NodeResourcesFit: lodiav1alpha1.NodeResourcesFit{ScoringStrategy: lodiav1alpha1.ScoringStrategy{Type: "MostAllocated"}}}
			})
			file := schedulerFile(cp)
			byHand(t, file, func() { c.strip(file) })
			if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-scheduler")); err != nil {
				t.Fatal(err)
			}

			unanswered := operatorAt(unpaused(), next)
			unanswered.Reader = interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if key.Name == file.Name {
					return apierrors.NewServiceUnavailable("the API server is starting")
				}
				return c.Get(ctx, key, obj, opts...)
			}})
			buildertest.Drive(unanswered)
			if err := heldPass(t, unanswered, cp); err == nil || apistatus.Refused(err) {
				t.Fatalf("a held pass whose read of the stored file got no answer returned %v", err)
			}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: "dev-kube-scheduler"}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
				t.Errorf("a held pass whose read of the stored file got no answer created the scheduler: %v", err)
			}

			held := operatorAt(unpaused(), next)
			passOf(t, held, cp)
			if created := hashes(t, cp)["kube-scheduler"]; created != stored {
				t.Errorf("the Deployment a held pass created hashes %s, want %s, the stored file's, which its pods mount", created, stored)
			}
			unchanged(t, file, "a held pass")

			grant(t, cp)
			passOf(t, held, cp)
			written := schedulerFile(cp)
			if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(written), written); err != nil || !strings.Contains(written.Data["scheduler-config.json"], `"type":"MostAllocated"`) {
				t.Errorf("the grant's pass wrote the scheduler's file %v, %v", written.Data, err)
			}
			if granted := hashes(t, cp)["kube-scheduler"]; granted == stored {
				t.Errorf("the grant's write of the spec's file leaves the restart hash at %s", granted)
			}
		})
	}
}

func TestAPassWithAReportOutsideTheTableLeavesAStoredSchedulerFileAndCreatesAMissingOne(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	r := operatorAt(unpaused(), revision)
	passOf(t, r, cp)
	applyStatus(t, cp, "test/components", anOldAPIServer())
	file := storedByHand(t, cp)
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
	passOf(t, r, cp)
	if err := expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable); err != nil {
		t.Fatal(err)
	}
	unchanged(t, file, "a pass with a report outside the table")

	var tried []string
	trying := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if dryRun(opts) {
			tried = append(tried, kindOf(t, obj)+" "+keyOf(t, obj).Name)
		}
		return c.Apply(ctx, obj, opts...)
	}})
	applyStatus(t, cp, "test/components", anOldAPIServer())
	if err := heldPass(t, operatorAt(trying, next), cp); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(tried, "Deployment dev-kube-apiserver") || slices.Contains(tried, "ConfigMap dev-scheduler-config") {
		t.Errorf("a held pass with a report outside the table tried %v, want the API server's Deployment and not the stored scheduler file", tried)
	}
	unchanged(t, file, "a held pass with a report outside the table")

	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	applyStatus(t, cp, "test/components", anOldAPIServer())
	if err := k8s.Delete(t.Context(), file); err != nil {
		t.Fatal(err)
	}
	predecessor := metav1.OwnerReference{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: cp.Name, UID: "5d1e8a52-5f0e-4bd3-a1a8-0f3c0e6a8b11", Controller: new(true)}
	file = schedulerFile(cp)
	file.Labels = map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	file.OwnerReferences = []metav1.OwnerReference{predecessor}
	file.Data = map[string]string{"scheduler-config.json": anotherFile}
	if err := k8s.Create(t.Context(), file); err != nil {
		t.Fatal(err)
	}
	passOf(t, r, cp)
	if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonObjectsControlledElsewhere || !strings.Contains(c.Message, fmt.Sprintf("ConfigMap dev-scheduler-config is controlled by ControlPlane dev (UID %s)", predecessor.UID)) {
		t.Errorf("APIServerReady over a predecessor's scheduler file is %s %q", c.Reason, c.Message)
	}
	unchanged(t, file, "a pass over a predecessor's file")

	if err := k8s.Delete(t.Context(), file); err != nil {
		t.Fatal(err)
	}
	applyStatus(t, cp, "test/components", anOldAPIServer())
	passOf(t, r, cp)
	if err := expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
		t.Error(err)
	}
	want, err := schedulerconfig.File("/etc/lodia/kubeconfig/"+lodiav1alpha1.KubeconfigKey, lodiav1alpha1.NodeResourcesFit{})
	if err != nil {
		t.Fatal(err)
	}
	created := &corev1.ConfigMap{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(file), created); err != nil || created.Data["scheduler-config.json"] != string(want) || !metav1.IsControlledBy(created, get(t, cp)) {
		t.Errorf("a pass with a report outside the table over a missing scheduler file wrote %v, controlled by %v: %v", created.Data, metav1.GetControllerOf(created), err)
	}
}

func TestAScoringStrategyEditedIntoARunningControlPlaneRollsTheSchedulerAloneOnTheFileWithTheDefaultsTheAPIServerWrote(t *testing.T) {
	t.Parallel()
	cp := running(t)
	before, generations := hashes(t, cp), generationsOf(t, cp)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.Scheduler = &lodiav1alpha1.Scheduler{NodeResourcesFit: lodiav1alpha1.NodeResourcesFit{ScoringStrategy: lodiav1alpha1.ScoringStrategy{Type: "MostAllocated"}}}
	})
	testenv.Eventually(t, func() error {
		if hashes(t, cp)["kube-scheduler"] == before["kube-scheduler"] {
			return fmt.Errorf("the scheduler still hashes %s", before["kube-scheduler"])
		}
		return nil
	})
	after := hashes(t, cp)
	if after["kube-apiserver"] != before["kube-apiserver"] || after["kube-controller-manager"] != before["kube-controller-manager"] {
		t.Errorf("restart hashes %v, then %v: want the scheduler's alone to change", before, after)
	}
	rolled := generationsOf(t, cp)
	if rolled["kube-apiserver"] != generations["kube-apiserver"] || rolled["kube-controller-manager"] != generations["kube-controller-manager"] || rolled["kube-scheduler"] == generations["kube-scheduler"] {
		t.Errorf("generations %v, then %v: want the scheduler's alone to move", generations, rolled)
	}
	file := schedulerFile(cp)
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(file), file); err != nil {
		t.Fatal(err)
	}
	want := `"profiles":[{"schedulerName":"default-scheduler","pluginConfig":[{"name":"NodeResourcesFit","args":{"scoringStrategy":{"type":"MostAllocated","resources":[{"name":"cpu","weight":1},{"name":"memory","weight":1}]}}}]}]`
	if got := file.Data["scheduler-config.json"]; !strings.Contains(got, want) {
		t.Errorf("the scheduler's file is\n%s\nwant it to hold\n%s", got, want)
	}
}
