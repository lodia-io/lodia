// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/duration"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/podstatus"
)

// A rehearsal's answer, written once on its Job: proven, failed or none, when, and its words.
const (
	AnswerAnnotation   = "lodia.io/rehearsal-answer"
	AnsweredAnnotation = "lodia.io/rehearsal-answered"
	WordsAnnotation    = "lodia.io/rehearsal-words"
)

// ResumedAnnotation is when Places resumed the Job.
const ResumedAnnotation = "lodia.io/rehearsal-resumed"

type Answer string

const (
	// Proven is a Job that completed: the copy came back.
	Proven Answer = "proven"
	// Failed is a copy that is wrong: a container ended with 3, or every attempt with 4.
	Failed Answer = "failed"
	// None is everything else: a store that is away, a kill for memory, no node, a node that went.
	None Answer = "none"
)

const (
	// Deadline ends a Job that runs for long, also where the Job controller does not.
	Deadline = time.Hour
	// attempts are how often a pod that ends without an answer runs, and the ends with 4 that say that the copy does not start.
	attempts = 3
)

// These end a Job that would hold its place for an hour and do nothing: one whose pod finds no node, and one that the Job controller does not start.
const (
	NoNodeWithin  = 5 * time.Minute
	NoStartWithin = 5 * time.Minute
)

const (
	lookAgain = 5 * time.Second
	// No event says that the kubelet cannot start a container, so a pod with one that waits is looked at again.
	startAgain = 5 * time.Minute
)

// State is what a Job says, once it has an answer.
type State struct {
	Answer Answer
	At     time.Time
	Words  string
}

// Of is the answer written on job, empty without one.
func Of(job *batchv1.Job) State {
	answer := Answer(job.Annotations[AnswerAnnotation])
	at, err := time.Parse(time.RFC3339, job.Annotations[AnsweredAnnotation])
	if answer == "" || err != nil {
		return State{}
	}
	return State{Answer: answer, At: at, Words: job.Annotations[WordsAnnotation]}
}

// Judge writes the answer of a resumed Job on it, read live from the Job and its pods.
// Without one it returns what the Job waits for, and when to look again; a Job over without Kubernetes saying so is answered None and suspended.
// A conflict on the answer's write comes back as the error, for the next pass to judge again.
func Judge(ctx context.Context, c client.Client, live client.Reader, now time.Time, manager string, job *batchv1.Job) (State, string, time.Duration, error) {
	read := &batchv1.Job{}
	if err := live.Get(ctx, client.ObjectKeyFromObject(job), read); err != nil {
		return State{}, "", 0, fmt.Errorf("read Job %s: %w", job.Name, err)
	}
	if state := Of(read); state.Answer != "" || read.UID != job.UID {
		return state, "", 0, nil
	}
	pods := &corev1.PodList{}
	if err := live.List(ctx, pods, client.InNamespace(read.Namespace), client.MatchingLabels{batchv1.ControllerUidLabel: string(read.UID)}); err != nil {
		return State{}, "", 0, fmt.Errorf("list the pods of Job %s: %w", read.Name, err)
	}
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return a.CreationTimestamp.Compare(b.CreationTimestamp.Time) })
	answer, words, over := judged(read, pods.Items)
	if answer == "" {
		var waiting string
		var wake time.Duration
		if words, waiting, wake = overdue(read, pods.Items, now); words == "" {
			return State{}, waiting, wake, nil
		}
		answer, over = None, true
	}
	state := State{Answer: answer, At: now.UTC().Truncate(time.Second), Words: words}
	patch := client.MergeFromWithOptions(read.DeepCopy(), client.MergeFromWithOptimisticLock{})
	metav1.SetMetaDataAnnotation(&read.ObjectMeta, AnswerAnnotation, string(state.Answer))
	metav1.SetMetaDataAnnotation(&read.ObjectMeta, AnsweredAnnotation, state.At.Format(time.RFC3339))
	metav1.SetMetaDataAnnotation(&read.ObjectMeta, WordsAnnotation, state.Words)
	if over {
		read.Spec.Suspend = new(true)
	}
	if err := c.Patch(ctx, read, patch, client.FieldOwner(manager)); err != nil {
		return State{}, "", 0, fmt.Errorf("write the answer on Job %s: %w", read.Name, err)
	}
	return state, "", 0, nil
}

// judged is the answer of a Job that Kubernetes ended, or one of whose containers ended with 3.
// over says that it still runs, and has to be suspended.
func judged(job *batchv1.Job, pods []corev1.Pod) (Answer, string, bool) {
	for _, pod := range slices.Backward(pods) {
		if c := exited(pod, func(t *corev1.ContainerStateTerminated) bool { return t.ExitCode == exitFailed }); c != nil {
			return Failed, ended(c), !finished(job)
		}
	}
	if failed := conditionOf(job, batchv1.JobFailed); failed != nil && failed.Reason == batchv1.JobReasonPodFailurePolicy {
		return Failed, apistatus.Line(failed.Message), false
	}
	switch {
	case condition(job, batchv1.JobComplete):
		for _, pod := range slices.Backward(pods) {
			if i := slices.IndexFunc(pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool { return c.Name == "check" }); i >= 0 && pod.Status.Phase == corev1.PodSucceeded {
				if t := pod.Status.ContainerStatuses[i].State.Terminated; t != nil {
					return Proven, apistatus.Line(t.Message), false
				}
			}
		}
		return Proven, "the Job completed", false
	case !condition(job, batchv1.JobFailed):
		return "", "", false
	}
	var counted []corev1.Pod
	for _, pod := range pods {
		disrupted := slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue
		})
		if pod.Status.Phase == corev1.PodFailed && !disrupted {
			counted = append(counted, pod)
		}
	}
	noStart := len(counted) >= attempts && !slices.ContainsFunc(counted, func(pod corev1.Pod) bool {
		return exited(pod, func(t *corev1.ContainerStateTerminated) bool { return t.ExitCode == exitNoStart }) == nil
	})
	if noStart {
		return Failed, fmt.Sprintf("the restored etcd does not start, in each of %d attempts; the last: %s", len(counted), lastEnd(counted[len(counted)-1])), false
	}
	words := "the Job failed (" + conditionOf(job, batchv1.JobFailed).Reason + ")"
	if len(counted) == 0 {
		return None, words + ", and none of its pods says why", false
	}
	return None, words + "; its last pod: " + lastEnd(counted[len(counted)-1]), false
}

// overdue says why a Job that Kubernetes has not ended is over, or else what it waits for and when it would be over.
func overdue(job *batchv1.Job, pods []corev1.Pod, now time.Time) (string, string, time.Duration) {
	// The Job controller sets startTime when it resumes a Job, and the deadline counts from then
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controller/job/job_controller.go#L1184-L1191).
	// A Job created long ago may have waited for a place.
	if job.Status.StartTime == nil {
		if resumed, err := time.Parse(time.RFC3339, job.Annotations[ResumedAnnotation]); err == nil && now.Sub(resumed) >= NoStartWithin {
			return "the Job controller did not start the Job within " + duration.HumanDuration(NoStartWithin), "", 0
		}
		return "", "the Job controller to start it", lookAgain
	}
	started := job.Status.StartTime.Time
	if age := now.Sub(started); age >= Deadline {
		return fmt.Sprintf("the Job ran for %s, past its deadline of %s", duration.HumanDuration(age), duration.HumanDuration(Deadline)), "", 0
	}
	wake := started.Add(Deadline).Sub(now)
	var active *corev1.Pod
	for i, pod := range slices.Backward(pods) {
		if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed && pod.DeletionTimestamp.IsZero() {
			active = &pods[i]
			break
		}
	}
	switch {
	// A pod that a node drops is replaced only after the Job controller's backoff, so a Job without pods waits for its deadline
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controller/job/job_controller.go#L1822-L1834).
	// No condition of a Job says that a pod is refused
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controller/controller_utils.go#L596-L603).
	case active == nil && len(pods) == 0:
		return "", "a pod: see the Job's events", wake
	case active == nil:
		return "", "its next pod or its end: see the Job's events", wake
	case active.Spec.NodeName == "":
		why := unscheduled(active)
		if waited := now.Sub(active.CreationTimestamp.Time); waited >= NoNodeWithin {
			return "pod " + active.Name + " found no node within " + duration.HumanDuration(NoNodeWithin) + why, "", 0
		}
		wake = min(wake, active.CreationTimestamp.Add(NoNodeWithin).Sub(now))
		if why == "" {
			// No event of the Job says when the scheduler has looked at its pod.
			wake = min(wake, lookAgain)
		}
		return "", "a node for pod " + active.Name + why, wake
	}
	if slices.ContainsFunc(slices.Concat(active.Status.InitContainerStatuses, active.Status.ContainerStatuses), func(c corev1.ContainerStatus) bool { return c.State.Waiting != nil }) {
		wake = min(wake, startAgain)
	}
	waiting := "the answer of pod " + active.Name
	if container, why := podstatus.Waiting(active); why != "" {
		waiting += ", whose container " + container + " waits: " + why
	}
	return "", waiting, wake
}

// unscheduled is what the scheduler says of a pod without a node, after a colon, and empty until it says something.
func unscheduled(pod *corev1.Pod) string {
	if c := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodScheduled }); c >= 0 {
		return ": " + pod.Status.Conditions[c].Reason + ": " + apistatus.Line(pod.Status.Conditions[c].Message)
	}
	return ""
}

func finished(job *batchv1.Job) bool {
	return condition(job, batchv1.JobComplete) || condition(job, batchv1.JobFailed)
}

func condition(job *batchv1.Job, conditionType batchv1.JobConditionType) bool {
	return conditionOf(job, conditionType) != nil
}

func conditionOf(job *batchv1.Job, conditionType batchv1.JobConditionType) *batchv1.JobCondition {
	for i := range job.Status.Conditions {
		if c := &job.Status.Conditions[i]; c.Type == conditionType && c.Status == corev1.ConditionTrue {
			return c
		}
	}
	return nil
}

func exited(pod corev1.Pod, matches func(*corev1.ContainerStateTerminated) bool) *corev1.ContainerStatus {
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for i := range statuses {
			if t := statuses[i].State.Terminated; t != nil && matches(t) {
				return &statuses[i]
			}
		}
	}
	return nil
}

func ended(c *corev1.ContainerStatus) string {
	t := c.State.Terminated
	if message := apistatus.Line(t.Message); message != "" {
		// A container is OOMKilled also where only its etcd or etcdbrctl was, and its words then name just the signal
		// (https://github.com/containerd/containerd/blob/v2.4.4/internal/cri/server/events.go#L199-L200).
		if t.Reason == "OOMKilled" {
			return c.Name + " (" + t.Reason + "): " + message
		}
		return c.Name + ": " + message
	}
	out := fmt.Sprintf("%s exited with code %d", c.Name, t.ExitCode)
	if t.Reason != "" {
		out += " (" + t.Reason + ")"
	}
	return out
}

// lastEnd is the container of a failed pod that ended it: the one that ended with an error, or the pod's own reason.
func lastEnd(pod corev1.Pod) string {
	if c := exited(pod, func(t *corev1.ContainerStateTerminated) bool { return t.ExitCode != 0 }); c != nil {
		return pod.Name + ": " + ended(c)
	}
	return fmt.Sprintf("%s: %s: %s", pod.Name, cmp.Or(pod.Status.Reason, string(pod.Status.Phase)), apistatus.Line(pod.Status.Message))
}
