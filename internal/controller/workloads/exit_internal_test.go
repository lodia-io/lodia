// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	fatal      = `F1128 12:06:53.914442   32563 hooks.go:204] PostStartHook "scheduling/bootstrap-system-priority-classes" failed: unable to add default system priority classes: priorityclasses.scheduling.k8s.io "system-node-critical" is forbidden: not yet ready to handle request`
	fatalToo   = `F1128 12:06:53.915120   32563 hooks.go:204] PostStartHook "start-service-ip-repair-controllers" failed: unable to perform initial IP and Port allocation check (timeout)`
	afterFatal = `E1128 12:06:53.965438   32563 storage_rbac.go:232] "Unhandled Error" err="unable to reconcile clusterrole.rbac.authorization.k8s.io/cluster-admin: clusterroles.rbac.authorization.k8s.io \"cluster-admin\" is forbidden: not yet ready to handle request" logger="UnhandledError"`
	goPanic    = "panic: runtime error: index out of range [3] with length 3\n\ngoroutine 1 [running]:\nmain.serve(0x14000134000)\n\t/src/cmd/lodia-signer/main.go:81 +0x1c\nmain.main()\n\t/src/cmd/lodia-signer/main.go:42 +0x30\n"
)

func oneSpaced(line string) string { return strings.Join(strings.Fields(line), " ") }

func TestTheExitNamedIsTheNewestOfAPodNotReadyWithTheLineItExitedOnBounded(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	pod := func(name string, created time.Time, ready, deleting bool, message string) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(created)}}
		if deleting {
			p.DeletionTimestamp = new(metav1.NewTime(created))
		}
		readiness := corev1.ConditionFalse
		if ready {
			readiness = corev1.ConditionTrue
		}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: readiness}}
		if message != "-" {
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: scheduler, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: message}}}}
		}
		return p
	}
	long := strings.Repeat("x", 2000)
	for _, c := range []struct {
		name string
		pods []corev1.Pod
		want string
	}{
		{"the newest of two", []corev1.Pod{pod("b", at.Add(time.Second), false, false, "Error: b"), pod("a", at, false, false, "Error: a")}, "pod b last exited 1 (Error): Error: b"},
		{"by name within a second", []corev1.Pod{pod("a", at, false, false, "Error: a"), pod("b", at, false, false, "Error: b")}, "pod b last exited 1 (Error): Error: b"},
		{"a ready one left out", []corev1.Pod{pod("b", at.Add(time.Second), true, false, "Error: b"), pod("a", at, false, false, "Error: a")}, "pod a last exited 1 (Error): Error: a"},
		{"one being deleted left out", []corev1.Pod{pod("b", at.Add(time.Second), false, true, "Error: b"), pod("a", at, false, false, "Error: a")}, "pod a last exited 1 (Error): Error: a"},
		{"one that never exited left out", []corev1.Pod{pod("b", at.Add(time.Second), false, false, "-"), pod("a", at, false, false, "Error: a")}, "pod a last exited 1 (Error): Error: a"},
		{"the last line after the usage", []corev1.Pod{pod("a", at, false, false, "Usage:\n  kube-scheduler [flags]\n\nError: invalid argument \"yes\" for \"--profiling\" flag: strconv.ParseBool: parsing \"yes\": invalid syntax\n\n")}, `pod a last exited 1 (Error): Error: invalid argument "yes" for "--profiling" flag: strconv.ParseBool: parsing "yes": invalid syntax`},
		{"the fatal line before another goroutine's error", []corev1.Pod{pod("a", at, false, false, fatal+"\n"+afterFatal+"\n")}, "pod a last exited 1 (Error): " + oneSpaced(fatal)},
		{"the first of two fatal lines", []corev1.Pod{pod("a", at, false, false, fatal+"\n"+fatalToo+"\n")}, "pod a last exited 1 (Error): " + oneSpaced(fatal)},
		{"the last line after one that only starts as a fatal line does", []corev1.Pod{pod("a", at, false, false, "F1128 12:06:53 is no klog header\nError: a\n")}, "pod a last exited 1 (Error): Error: a"},
		{"Go's panic before its stack", []corev1.Pod{pod("a", at, false, false, goPanic)}, "pod a last exited 1 (Error): panic: runtime error: index out of range [3] with length 3"},
		{"Go's fatal error before the goroutines", []corev1.Pod{pod("a", at, false, false, "fatal error: concurrent map writes\n\ngoroutine 7 [running]:\ninternal/runtime/maps.fatal({0x1a2b3c, 0x15})\n\t/usr/local/go/src/runtime/panic.go:1062 +0x18\n")}, "pod a last exited 1 (Error): fatal error: concurrent map writes"},
		{"the fatal line before a panic", []corev1.Pod{pod("a", at, false, false, fatal+"\n"+goPanic)}, "pod a last exited 1 (Error): " + oneSpaced(fatal)},
		{"the last line after one that only holds a panic", []corev1.Pod{pod("a", at, false, false, `E1128 12:06:53.965438   32563 run.go:72] "command failed" err="panic: in a value"`+"\nError: a\n")}, "pod a last exited 1 (Error): Error: a"},
		{"no message", []corev1.Pod{pod("a", at, false, false, "")}, "pod a last exited 1 (Error)"},
		{"a long line cut", []corev1.Pod{pod("a", at, false, false, long)}, "pod a last exited 1 (Error): " + long[:511] + "…"},
		{"none", nil, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := newestExit(c.pods, scheduler); got != c.want {
				t.Errorf("newestExit is %q, want %q", got, c.want)
			}
		})
	}
}

func TestAnExitOfAContainerWhoseLogCarriesATenantsTextPointsToItsLogWithoutAQuote(t *testing.T) {
	t.Parallel()
	forged := "Error: a webhook said no\n" + fatal + "\n"
	pod := func(component string, init ...corev1.ContainerStatus) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "a"}}
		p.Spec.InitContainers = []corev1.Container{{Name: "konnectivity-server", RestartPolicy: new(corev1.ContainerRestartPolicyAlways)}}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: component, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: forged}}}}
		p.Status.InitContainerStatuses = init
		return p
	}
	sidecar := corev1.ContainerStatus{Name: "konnectivity-server", LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 2, Reason: "Error", Message: forged, FinishedAt: metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)),
	}}}
	for _, c := range []struct {
		name, component string
		pod             corev1.Pod
		want            string
	}{
		{"kube-apiserver", apiServer, pod(apiServer), "pod a last exited 1 (Error); the reason is in the previous log of its kube-apiserver container"},
		{"kube-controller-manager", controllerManager, pod(controllerManager), "pod a last exited 1 (Error); the reason is in the previous log of its kube-controller-manager container"},
		{"konnectivity-server", apiServer, pod("other", sidecar), "pod a's konnectivity-server last exited 2 (Error); the reason is in the previous log of its konnectivity-server container"},
		{"kube-scheduler, quoted", scheduler, pod(scheduler), "pod a last exited 1 (Error): " + oneSpaced(fatal)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := newestExit([]corev1.Pod{c.pod}, c.component); got != c.want {
				t.Errorf("newestExit is %q, want %q", got, c.want)
			}
		})
	}
}

func TestTheExitNamedIsTheLastOfAPodsContainersAndAGateThatEndedWith0IsNone(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	ended := func(name string, code int32, reason string, finished time.Duration) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: name, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: code, Reason: reason, Message: name + " ended", FinishedAt: metav1.NewTime(at.Add(finished)),
		}}}
	}
	pod := func(own []corev1.ContainerStatus, init ...corev1.ContainerStatus) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "a", CreationTimestamp: metav1.NewTime(at)}}
		p.Spec.InitContainers = []corev1.Container{
			{Name: "konnectivity-server", RestartPolicy: new(corev1.ContainerRestartPolicyAlways)},
			{Name: "lodia-signer", RestartPolicy: new(corev1.ContainerRestartPolicyAlways)},
			{Name: "konnectivity-gate"},
		}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		p.Status.ContainerStatuses, p.Status.InitContainerStatuses = own, init
		return p
	}
	gateDone := corev1.ContainerStatus{Name: "konnectivity-gate", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed", FinishedAt: metav1.NewTime(at.Add(time.Hour))}}}
	for _, c := range []struct {
		name string
		pod  corev1.Pod
		want string
	}{
		{"a native sidecar killed at its limit", pod(nil, gateDone, ended("konnectivity-server", 137, "OOMKilled", time.Minute)), "pod a's konnectivity-server last exited 137 (OOMKilled)"},
		{"a sidecar whose log carries a tenant's text, ended with 0 after a failed probe", pod(nil, gateDone, ended("konnectivity-server", 0, "Completed", time.Minute)), "pod a's konnectivity-server last exited 0 (Completed)"},
		{"a sidecar that ended with 0 after a failed probe", pod(nil, ended("lodia-signer", 0, "Completed", time.Minute)), "pod a's lodia-signer last exited 0 (Completed): lodia-signer ended"},
		{"a failed gate", pod(nil, ended("konnectivity-gate", 1, "Error", time.Minute)), "pod a's konnectivity-gate last exited 1 (Error): konnectivity-gate ended"},
		{"a gate that ended with 0", pod(nil, gateDone), ""},
		{"the later of two, a sidecar's", pod([]corev1.ContainerStatus{ended(apiServer, 1, "Error", time.Minute)}, gateDone, ended("lodia-signer", 2, "Error", 2*time.Minute)), "pod a's lodia-signer last exited 2 (Error): lodia-signer ended"},
		{"the later of two, the component's", pod([]corev1.ContainerStatus{ended(apiServer, 1, "Error", 2*time.Minute)}, gateDone, ended("lodia-signer", 2, "Error", time.Minute)), "pod a last exited 1 (Error); the reason is in the previous log of its kube-apiserver container"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := newestExit([]corev1.Pod{c.pod}, apiServer); got != c.want {
				t.Errorf("newestExit is %q, want %q", got, c.want)
			}
		})
	}
}

func TestThePodNamedAsNotStartedIsTheNewestSuch(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	const image = `Back-off pulling image "registry.example/kube-scheduler:v1.38.1"`
	pod := func(name string, after time.Duration, reason string, last *corev1.ContainerStateTerminated) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(at.Add(after))}}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: scheduler, Started: new(false), State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: image}}, LastTerminationState: corev1.ContainerState{Terminated: last},
		}}
		return p
	}
	unscheduled := pod("c", 2*time.Second, "", nil)
	unscheduled.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Message: "0/3 nodes are available: 3 Insufficient cpu."}}
	deleted := pod("d", 3*time.Second, "ImagePullBackOff", nil)
	deleted.DeletionTimestamp = new(metav1.NewTime(at))
	exited := pod("e", 4*time.Second, "CrashLoopBackOff", &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"})
	waits, made := pod("a", 0, "ImagePullBackOff", nil), pod("f", 5*time.Second, "ContainerCreating", nil)
	runs := func(name string, after time.Duration, started bool, last *corev1.ContainerStateTerminated) corev1.Pod {
		p := pod(name, after, "", last)
		p.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(at)}}
		p.Status.ContainerStatuses[0].Started = &started
		return p
	}
	ended := &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error"}
	for _, c := range []struct {
		name string
		pods []corev1.Pod
		want string
	}{
		{"one that waits for its image", []corev1.Pod{waits}, "pod a waits: ImagePullBackOff: " + image},
		{"the newest of two, without a node", []corev1.Pod{unscheduled, waits}, "pod c is not scheduled: 0/3 nodes are available: 3 Insufficient cpu."},
		{"newer ones left out: deleted, exited and being made", []corev1.Pod{waits, deleted, exited, made}, "pod a waits: ImagePullBackOff: " + image},
		{"none", []corev1.Pod{deleted, exited, made}, ""},
		{"one that runs and has not started since its last exit", []corev1.Pod{waits, runs("g", 6*time.Second, false, ended)}, "pod g runs and has not started up; the reason is in the log of its kube-scheduler container"},
		{"one that has started", []corev1.Pod{waits, runs("g", 6*time.Second, true, nil)}, "pod a waits: ImagePullBackOff: " + image},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := newestUnstarted(c.pods, scheduler, at.Add(time.Hour)); got != c.want {
				t.Errorf("newestUnstarted is %q, want %q", got, c.want)
			}
		})
	}
}

func deploymentsServing() map[string]*appsv1.Deployment {
	deployments := map[string]*appsv1.Deployment{}
	for _, component := range components {
		deployments[component] = &appsv1.Deployment{
			Spec:   appsv1.DeploymentSpec{Replicas: new(int32(1))},
			Status: appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
		}
	}
	return deployments
}

func TestAPodThatTheAPIServerRefusesIsQuotedFromItsDeployment(t *testing.T) {
	t.Parallel()
	const quota = `pods "dev-1" is forbidden: exceeded quota: small, requested: pods=1, used: pods=4, limited: pods=4`
	for _, c := range []struct {
		name, component string
		ready           int32
		held            bool
		status          corev1.ConditionStatus
		reason          string
		want            metav1.ConditionStatus
		message         string
	}{
		{"no pod of it is there", apiServer, 0, false, corev1.ConditionTrue, "FailedCreate", metav1.ConditionFalse, "kube-apiserver has 0 of 1 replicas ready: " + quota},
		{"the old one serves", apiServer, 1, false, corev1.ConditionTrue, "FailedCreate", metav1.ConditionTrue, "kube-apiserver's next pod is refused: " + quota},
		{"the held controller manager's", controllerManager, 0, true, corev1.ConditionTrue, "FailedCreate", metav1.ConditionTrue, "kube-controller-manager has 0 of 1 replicas ready while Lodia holds its leader Lease: " + quota},
		{"a pod that is not deleted", apiServer, 0, false, corev1.ConditionTrue, "FailedDelete", metav1.ConditionFalse, "kube-apiserver has 0 of 1 replicas ready"},
		{"once it is over", apiServer, 0, false, corev1.ConditionFalse, "FailedCreate", metav1.ConditionFalse, "kube-apiserver has 0 of 1 replicas ready"},
	} {
		t.Run(c.name, func(t *testing.T) {
			deployments := deploymentsServing()
			deployments[c.component].Status.ReadyReplicas = c.ready
			deployments[c.component].Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentReplicaFailure, Status: c.status, Reason: c.reason, Message: quota}}
			if got := availability(deployments, "", c.held, nil); got.Status != c.want || got.Message != c.message {
				t.Errorf("APIServerReady is %s %q, want %s %q", got.Status, got.Message, c.want, c.message)
			}
		})
	}
}

func TestTheReasonOfACopyThatDidNotStartIsItsContainersWhereItHasOne(t *testing.T) {
	t.Parallel()
	waits := func(name, reason, message string) []corev1.ContainerStatus {
		return []corev1.ContainerStatus{{Name: name, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}}}
	}
	for _, c := range []struct {
		name   string
		status corev1.PodStatus
		want   string
	}{
		{"its API server's image", corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: waits(apiServer, "ImagePullBackOff", `Back-off pulling image "mirror.example/kube-apiserver:v1.38.1"`)},
			`container kube-apiserver ImagePullBackOff: Back-off pulling image "mirror.example/kube-apiserver:v1.38.1"`},
		{"an init container's before it", corev1.PodStatus{Phase: corev1.PodPending, InitContainerStatuses: waits("snapshot", "ImagePullBackOff", "no such image"), ContainerStatuses: waits(apiServer, "PodInitializing", "")},
			"init container snapshot ImagePullBackOff: no such image"},
		{"none", corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: waits(apiServer, "ContainerCreating", "")}, "the pod is Pending"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := lastReason(&corev1.Pod{Status: c.status}); got != c.want {
				t.Errorf("lastReason is %q, want %q", got, c.want)
			}
		})
	}
}

func TestAHeldControllerManagerWithNoReadyReplicaStillNamesItsNewReplicasExit(t *testing.T) {
	t.Parallel()
	deployments := deploymentsServing()
	deployments[controllerManager].Status = appsv1.DeploymentStatus{Replicas: 2, UpdatedReplicas: 1}
	exit := "pod b last exited 1 (Error); the reason is in the previous log of its kube-controller-manager container"
	c := availability(deployments, "", true, map[string]string{controllerManager: exit})
	if c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "while Lodia holds its leader Lease; "+controllerManager+"'s "+exit) {
		t.Errorf("APIServerReady is %+v, want the held controller manager's exit named", c)
	}
}

func TestTheRehearsalQuotesTheLineAnExitEndedOn(t *testing.T) {
	t.Parallel()
	gate := `E1128 07:25:08.365324       1 run.go:72] "command failed" err="unrecognized feature gate: APIServerTracing"`
	startUp := strings.Repeat("W1128 07:25:08.100000       1 options.go:249] a warning the start-up prints\n", 15)
	for _, c := range []struct{ name, message, want string }{
		{"a line alone", gate, "1 (Error): " + oneSpaced(gate)},
		{"the error after the start-up", startUp + gate + "\n", "1 (Error): " + oneSpaced(gate)},
		{"the fatal line before another goroutine's error", startUp + fatal + "\n" + afterFatal + "\n", "1 (Error): " + oneSpaced(fatal)},
		{"the first of two fatal lines", startUp + fatal + "\n" + fatalToo + "\n", "1 (Error): " + oneSpaced(fatal)},
		{"Go's panic after the start-up", startUp + goPanic, "1 (Error): panic: runtime error: index out of range [3] with length 3"},
		{"no message", "", "1 (Error)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			status := &corev1.ContainerStatus{LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: c.message}}}
			if got := exited(status); got != c.want {
				t.Errorf("exited is %q, want %q", got, c.want)
			}
		})
	}
}

func TestTheExitOfAStuckRollIsLookedForAfter15sThenAtTwiceTheTimeUpToFiveMinutes(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	stuck := func(conditions ...appsv1.DeploymentCondition) *appsv1.Deployment {
		return &appsv1.Deployment{Status: appsv1.DeploymentStatus{Conditions: conditions}}
	}
	progressed := stuck(appsv1.DeploymentCondition{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, Reason: "ReplicaSetUpdated", LastUpdateTime: metav1.NewTime(at)})
	timedOut := stuck(appsv1.DeploymentCondition{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: timedOutReason, LastUpdateTime: metav1.NewTime(at)})
	looked := func(after time.Duration) exitLook { return exitLook{at: at.Add(after)} }
	for _, c := range []struct {
		name       string
		deployment *appsv1.Deployment
		last       exitLook
		want       time.Duration
	}{
		{"the first look", progressed, exitLook{}, 15 * time.Second},
		{"after the first", progressed, looked(15 * time.Second), 45 * time.Second},
		{"after the second", progressed, looked(45 * time.Second), 105 * time.Second},
		{"after the third", progressed, looked(105 * time.Second), 225 * time.Second},
		{"after the fourth", progressed, looked(225 * time.Second), 465 * time.Second},
		{"after the fifth", progressed, looked(465 * time.Second), 765 * time.Second},
		{"an hour on", progressed, looked(time.Hour), 65 * time.Minute},
		{"the rollout progressed after the last look", progressed, looked(-time.Minute), -45 * time.Second},
		{"the rollout progressed after the component was first seen short", progressed, exitLook{since: at.Add(-time.Minute)}, 15 * time.Second},
		{"past its progress deadline", timedOut, looked(time.Second), 5*time.Minute + time.Second},
		{"without a Progressing condition", stuck(), looked(time.Second), 16 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := exitDue(c.deployment, c.last); !got.Equal(at.Add(c.want)) {
				t.Errorf("the pods are looked at %s after the rollout last progressed, want %s", got.Sub(at), c.want)
			}
		})
	}
	for name, d := range map[string]*appsv1.Deployment{"past its progress deadline": timedOut, "without a Progressing condition": stuck()} {
		if got := exitDue(d, exitLook{}); got.After(at) {
			t.Errorf("a new process looks at a Deployment %s at %s, want at once", name, got)
		}
	}
}

type onePod struct {
	client.Reader
	d      *appsv1.Deployment
	status corev1.PodStatus
	looks  int
}

func (r *onePod) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	switch list := list.(type) {
	case *appsv1.ReplicaSetList:
		r.looks++
		owner := *metav1.NewControllerRef(r.d, appsv1.SchemeGroupVersion.WithKind("Deployment"))
		list.Items = []appsv1.ReplicaSet{{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{owner}}}}
	case *corev1.PodList:
		list.Items = []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "a"}, Status: r.status}}
	}
	return nil
}

func TestTheLooksAtAComponentStartAnew15sAfterItIsShortOfAnotherNumberOfReplicas(t *testing.T) {
	t.Parallel()
	const unscheduled = "pod a is not scheduled: 0/3 nodes are available: 3 Insufficient cpu."
	start := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-scheduler", UID: "scheduler"},
		Spec:       appsv1.DeploymentSpec{Replicas: new(int32(3))},
		Status: appsv1.DeploymentStatus{Replicas: 3, UpdatedReplicas: 3, Conditions: []appsv1.DeploymentCondition{
			{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, Reason: "NewReplicaSetAvailable", LastUpdateTime: metav1.NewTime(start.Add(-time.Hour))},
		}},
	}
	pods, memory := &onePod{d: d, status: corev1.PodStatus{
		Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Message: "0/3 nodes are available: 3 Insufficient cpu."}},
	}}, &Memory{}
	for _, step := range []struct {
		name       string
		after      time.Duration
		generation int64
		available  int32
		looks      int
		line       string
		again      time.Duration
	}{
		{"a new process, long after the rollout", 0, 1, 2, 1, unscheduled, 5 * time.Minute},
		{"every replica available", time.Minute, 1, 3, 1, "", 0},
		{"a replica lost", 2 * time.Minute, 1, 2, 1, "", 15 * time.Second},
		{"15s after that", 135 * time.Second, 1, 2, 2, unscheduled, 30 * time.Second},
		{"between two looks", 140 * time.Second, 1, 2, 2, unscheduled, 25 * time.Second},
		{"another replica lost", 150 * time.Second, 1, 1, 2, "", 15 * time.Second},
		{"another template", 160 * time.Second, 2, 1, 2, "", 15 * time.Second},
		{"15s after the template", 175 * time.Second, 2, 1, 3, unscheduled, 30 * time.Second},
	} {
		d.Generation, d.Status.ObservedGeneration = step.generation, step.generation
		d.Status.ReadyReplicas, d.Status.AvailableReplicas = step.available, step.available
		lines, again := (&Parts{Reader: pods}).exits(t.Context(), &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}}, map[string]*appsv1.Deployment{scheduler: d}, memory, start.Add(step.after))
		if pods.looks != step.looks || lines[scheduler] != step.line || again != step.again {
			t.Errorf("%s: %d looks, %q and the next in %s; want %d, %q and %s", step.name, pods.looks, lines[scheduler], again, step.looks, step.line, step.again)
		}
	}
}

func TestAStartIsNamedAtTheSecondLookAtTheEarliest(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-kube-apiserver", UID: "api-server"},
		Spec:       appsv1.DeploymentSpec{Replicas: new(int32(1))},
		Status: appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1, Conditions: []appsv1.DeploymentCondition{
			{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, Reason: "ReplicaSetUpdated", LastUpdateTime: metav1.NewTime(start)},
		}},
	}
	pods, memory := &onePod{d: d, status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
		Name: apiServer, Started: new(false), State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(start)}},
	}}}}, &Memory{}
	for i, look := range []struct {
		after time.Duration
		line  string
	}{
		{29 * time.Second, ""},
		{73 * time.Second, "pod a runs and has not started up; the reason is in the log of its kube-apiserver container"},
	} {
		lines, _ := (&Parts{Reader: pods}).exits(t.Context(), &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"}}, map[string]*appsv1.Deployment{apiServer: d}, memory, start.Add(look.after))
		if pods.looks != i+1 || lines[apiServer] != look.line {
			t.Errorf("%s after the pod was made: %d looks and %q, want %d and %q", look.after, pods.looks, lines[apiServer], i+1, look.line)
		}
	}
}

func TestOnlyAContainerWhoseLogCarriesNoTenantsTextLeavesItAsItsTerminationMessage(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Endpoint:   lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{Hostnames: lodiav1alpha1.GatewayHostnames{Tunnel: "tunnel.dev.example.test"}}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{defaultURL}}
	containers := 0
	for _, d := range r.deployments() {
		for _, c := range slices.Concat(d.Spec.Template.Spec.InitContainers, d.Spec.Template.Spec.Containers) {
			containers++
			want := corev1.TerminationMessageFallbackToLogsOnError
			if c.Name == apiServer || c.Name == controllerManager || c.Name == "konnectivity-server" {
				want = corev1.TerminationMessageReadFile
			}
			if c.TerminationMessagePolicy != want {
				t.Errorf("%s's termination message policy is %q, want %q", c.Name, c.TerminationMessagePolicy, want)
			}
		}
	}
	if containers != 11 {
		t.Errorf("the Deployments hold %d containers, want 11", containers)
	}
}
