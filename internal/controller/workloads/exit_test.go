// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestANewReplicasExitIsNamedInAPass(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	component := "kube-scheduler"
	d := deployment(t, cp, component)
	foreign := d.DeepCopy()
	foreign.UID = "another-owner"
	replicaSet(t, foreign, "a-foreign", d.Spec.Template)
	current, older := stuck(t, cp, component)
	usage := strings.Repeat("      --some-flag string   what it does\n", 40)
	componentPod(t, cp, component, "a-old", current, true, nil)
	componentPod(t, cp, component, "b-earlier", current, false, exitedOn(usage+"Error: unknown flag: --earlier\n"))
	componentPod(t, cp, component, "c-new", current, false, exitedOn(usage+"Error: unknown flag: --concurrent-service-syncs\n\n"))
	componentPod(t, cp, component, "d-older", older, false, exitedOn("Error: unknown flag: --older\n"))
	evicted(t, componentPod(t, cp, component, "e-evicted", current, false, exitedOn("Error: unknown flag: --evicted\n")))
	componentPod(t, cp, component, "f-foreign", "a-foreign", false, exitedOn("Error: unknown flag: --foreign\n"))
	result, err := reconcile(t, operatorAt(unpaused(), revision), cp)
	if err != nil {
		t.Fatal(err)
	}
	want := "kube-scheduler's pod " + cp.Name + "-kube-scheduler-c-new last exited 1 (Error): Error: unknown flag: --concurrent-service-syncs"
	if c := condition(t, cp); c == nil || !strings.Contains(c.Message, want) || strings.Contains(c.Message, "--earlier") || strings.Contains(c.Message, "--some-flag") ||
		strings.Contains(c.Message, "--older") || strings.Contains(c.Message, "--evicted") || strings.Contains(c.Message, "--foreign") {
		t.Fatalf("APIServerReady is %+v, want its message to hold %q", c, want)
	}
	if result.RequeueAfter <= 0 || result.RequeueAfter > 15*time.Second {
		t.Errorf("a pass over a stuck rollout comes back after %s, want within 15s", result.RequeueAfter)
	}
}

func TestANewReplicaThatNeverStartsIsNamedInAPass(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	component := "kube-scheduler"
	current, _ := stuck(t, cp, component)
	componentPod(t, cp, component, "a-exited", current, false, exitedOn("Error: unknown flag: --misspelt\n"))
	pod := componentPod(t, cp, component, "b-waits", current, false, nil)
	image := fmt.Sprintf("Back-off pulling image %q", pod.Spec.Containers[0].Image)
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: image}}
	if err := k8s.Status().Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	passOf(t, operatorAt(unpaused(), revision), cp)
	want := "kube-scheduler's pod " + cp.Name + "-kube-scheduler-a-exited last exited 1 (Error): Error: unknown flag: --misspelt; pod " + pod.Name + " waits: ImagePullBackOff: " + image
	if c := condition(t, cp); c == nil || !strings.Contains(c.Message, want) {
		t.Fatalf("APIServerReady is %+v, want its message to hold %q", c, want)
	}
}

func TestARefusedReplicaIsQuotedByAPassThatReadsNoPod(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	const quota = `pods "dev-1" is forbidden: exceeded quota: small, requested: pods=1, used: pods=4, limited: pods=4`
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) {
		s.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue, Reason: "FailedCreate", Message: quota}}
	})
	passOf(t, operatorReading(withoutPods(t), revision), cp)
	if c := condition(t, cp); c == nil || !strings.Contains(c.Message, "kube-apiserver's next pod is refused: "+quota) {
		t.Fatalf("APIServerReady is %+v, want the refusal %q", c, quota)
	}
}

func TestTheReadOfAComponentsPodsIsBoundedAfterItsSelection(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	component := "kube-scheduler"
	current, older := stuck(t, cp, component)
	for i := range 20 {
		evicted(t, componentPod(t, cp, component, fmt.Sprintf("a-failed-%02d", i), current, false, exitedOn("Error: a failed one\n")))
		componentPod(t, cp, component, fmt.Sprintf("b-older-%02d", i), older, false, exitedOn("Error: an older one\n"))
	}
	for i := range 17 {
		componentPod(t, cp, component, fmt.Sprintf("c-%02d", i), current, false, exitedOn(fmt.Sprintf("Error: the current one %02d\n", i)))
	}
	passOf(t, operatorAt(unpaused(), revision), cp)
	want := "kube-scheduler's pod " + cp.Name + "-kube-scheduler-c-15 last exited 1 (Error): Error: the current one 15"
	if c := condition(t, cp); c == nil || !strings.Contains(c.Message, want) {
		t.Fatalf("APIServerReady is %+v, want its message to hold %q", c, want)
	}
}

func TestAFailedReadOfPodsWritesTheConditionWithoutTheExit(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	component := "kube-scheduler"
	current, _ := stuck(t, cp, component)
	componentPod(t, cp, component, "a-new", current, false, exitedOn("Error: unknown flag: --misspelt\n"))
	passOf(t, operatorAt(unpaused(), revision), cp)
	if c := condition(t, cp); c == nil || !strings.Contains(c.Message, "--misspelt") {
		t.Fatalf("APIServerReady is %+v, want the exit named", c)
	}
	reader := interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *appsv1.ReplicaSetList, *corev1.PodList:
				return errors.New("the management API server is unavailable")
			}
			return c.List(ctx, list, opts...)
		},
	})
	result, err := reconcile(t, operatorReading(reader, revision), cp)
	if err != nil {
		t.Fatalf("a failed read of pods fails the pass: %v", err)
	}
	if c := condition(t, cp); c == nil || c.Reason != lodiav1alpha1.ReasonReady || strings.Contains(c.Message, "last exited") {
		t.Fatalf("APIServerReady is %+v, want the count without the exit", c)
	}
	if result.RequeueAfter <= 0 || result.RequeueAfter > 15*time.Second {
		t.Errorf("the pass comes back after %s, want within 15s", result.RequeueAfter)
	}
}

func TestAHeldOrWaitingPassNamesANewReplicasExitAndComesBackWithin15s(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, revision string
		waits          bool
	}{
		{"held", next, false},
		{"waiting for certificates", revision, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := running(t)
			pause(t, cp)
			if c.waits {
				takeSecrets(t, cp, frontProxyKey)
			}
			component := "kube-controller-manager"
			current, _ := stuck(t, cp, component)
			componentPod(t, cp, component, "a-new", current, false, exitedOn("Error: unknown flag: --concurrent-service-syncs\n"))
			result, err := reconcile(t, operatorAt(unpaused(), c.revision), cp)
			if err != nil {
				t.Fatal(err)
			}
			if got := condition(t, cp); got == nil || !strings.Contains(got.Message, "kube-controller-manager's pod "+cp.Name+"-kube-controller-manager-a-new last exited 1 (Error)") {
				t.Fatalf("APIServerReady is %+v, want the exit named", got)
			}
			if result.RequeueAfter <= 0 || result.RequeueAfter > 15*time.Second {
				t.Errorf("the pass comes back after %s, want within 15s", result.RequeueAfter)
			}
		})
	}
}

func TestTheExitIsReadFromTheOldestReplicaSetOfTheCurrentTemplate(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	component := "kube-scheduler"
	d := deployment(t, cp, component)
	older := replicaSet(t, d, "z-older", d.Spec.Template)
	time.Sleep(time.Until(older.CreationTimestamp.Add(time.Second)))
	replicaSet(t, d, "a-younger", d.Spec.Template)
	setDeploymentStatus(t, cp, component, func(s *appsv1.DeploymentStatus) {
		s.Replicas, s.UpdatedReplicas, s.ReadyReplicas, s.AvailableReplicas = 2, 1, 1, 1
	})
	componentPod(t, cp, component, "a-of-the-older", "z-older", false, exitedOn("Error: the older ReplicaSet\n"))
	componentPod(t, cp, component, "b-of-the-younger", "a-younger", false, exitedOn("Error: the younger ReplicaSet\n"))
	passOf(t, operatorAt(unpaused(), revision), cp)
	want := "kube-scheduler's pod " + cp.Name + "-kube-scheduler-a-of-the-older last exited 1 (Error): Error: the older ReplicaSet"
	if c := condition(t, cp); c == nil || !strings.Contains(c.Message, want) {
		t.Fatalf("APIServerReady is %+v, want its message to hold %q", c, want)
	}
}

func TestTheExitOfANewReplicaIsLookedForOnceItsRolloutHasStoodStillFor15s(t *testing.T) {
	t.Parallel()
	cp := runningOnNodePort(t)
	pause(t, cp)
	var looks atomic.Int32
	b := operatorReading(interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, sets := list.(*appsv1.ReplicaSetList); sets {
				looks.Add(1)
			}
			return c.List(ctx, list, opts...)
		},
	}), revision)
	var began time.Time
	expect := func(when string, want int32, soonest, latest time.Duration) {
		t.Helper()
		result, err := reconcile(t, b, cp)
		if err != nil {
			t.Fatal(err)
		}
		if n := looks.Load(); n != want {
			t.Errorf("%s the passes looked %d times, want %d", when, n, want)
		}
		latest += time.Since(began)
		if result.RequeueAfter <= soonest || result.RequeueAfter > latest {
			t.Errorf("%s the pass comes back after %s, want within %s to %s", when, result.RequeueAfter, soonest, latest)
		}
	}
	began = time.Now()
	progressed(t, cp, "kube-scheduler", 0)
	expect("as the rollout progresses", 0, 0, 15*time.Second)
	began = time.Now()
	progressed(t, cp, "kube-scheduler", 20*time.Second)
	expect("20s after it progressed", 1, 30*time.Second, 40*time.Second)
	expect("right after the look", 1, 0, 40*time.Second)
}

func withoutPods(t *testing.T) client.Reader {
	return interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *appsv1.ReplicaSetList, *corev1.PodList:
				t.Errorf("a pass listed %T", list)
			}
			return c.List(ctx, list, opts...)
		},
	})
}

func TestAPassAtRestReadsNoReplicaSetOrPod(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	result, err := reconcile(t, operatorReading(withoutPods(t), revision), cp)
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter < 24*time.Hour {
		t.Errorf("a pass at rest comes back after %s, long before the first certificate is due", result.RequeueAfter)
	}
}

func stuck(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) (string, string) {
	t.Helper()
	d := deployment(t, cp, component)
	older := d.Spec.Template.DeepCopy()
	older.Annotations = map[string]string{"older": "true"}
	replicaSet(t, d, "b-older", *older)
	replicaSet(t, d, "current", d.Spec.Template)
	setDeploymentStatus(t, cp, component, func(s *appsv1.DeploymentStatus) {
		s.Replicas, s.UpdatedReplicas, s.ReadyReplicas, s.AvailableReplicas = 2, 1, 1, 1
	})
	return "current", "b-older"
}

func replicaSet(t *testing.T, d *appsv1.Deployment, hash string, template corev1.PodTemplateSpec) *appsv1.ReplicaSet {
	t.Helper()
	labels := maps.Clone(template.Labels)
	labels[appsv1.DefaultDeploymentUniqueLabelKey] = hash
	template.Labels = labels
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: d.Name + "-" + hash, Namespace: d.Namespace, Labels: labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(d, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
		},
		Spec: appsv1.ReplicaSetSpec{Replicas: new(int32(1)), Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: template},
	}
	if err := k8s.Create(t.Context(), rs); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), rs) })
	return rs
}

func progressed(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string, ago time.Duration) {
	t.Helper()
	setDeploymentStatus(t, cp, component, func(s *appsv1.DeploymentStatus) {
		s.Replicas, s.UpdatedReplicas, s.ReadyReplicas, s.AvailableReplicas = 2, 1, 1, 1
		s.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, Reason: "ReplicaSetUpdated", LastUpdateTime: metav1.NewTime(time.Now().Add(-ago))}}
	})
}

func exitedOn(message string) *corev1.ContainerStateTerminated {
	return &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: message}
}

func evicted(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	pod.Status.Phase, pod.Status.Reason = corev1.PodFailed, "Evicted"
	if err := k8s.Status().Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
}

func componentPod(t *testing.T, cp *lodiav1alpha1.ControlPlane, component, suffix, hash string, ready bool, ended *corev1.ContainerStateTerminated) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: cp.Name + "-" + component + "-" + suffix, Namespace: cp.Namespace,
			Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.ComponentLabel: component, appsv1.DefaultDeploymentUniqueLabelKey: hash},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: component, Image: "registry.k8s.io/" + component + ":" + version}}},
	}
	if err := k8s.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), pod) })
	readiness := corev1.ConditionFalse
	status := corev1.ContainerStatus{Name: component, Image: pod.Spec.Containers[0].Image, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, Ready: ready}
	if ready {
		readiness = corev1.ConditionTrue
	}
	if ended != nil {
		status.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
		status.LastTerminationState = corev1.ContainerState{Terminated: ended}
	}
	pod.Status = corev1.PodStatus{
		Phase:             corev1.PodRunning,
		Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: readiness}},
		ContainerStatuses: []corev1.ContainerStatus{status},
	}
	if err := k8s.Status().Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	return pod
}
