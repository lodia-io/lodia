// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal_test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/rehearsal"
)

var now = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

func scheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func job(name string, started time.Time, conditions ...batchv1.JobCondition) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a", UID: types.UID(name + "-uid"), Labels: map[string]string{contract.RehearsalLabel: contract.RestoreRehearsal}, CreationTimestamp: metav1.NewTime(started)},
		Spec:       batchv1.JobSpec{Suspend: new(false)},
		Status:     batchv1.JobStatus{StartTime: new(metav1.NewTime(started)), Conditions: conditions},
	}
}

func notStarted(j *batchv1.Job, resumed time.Time) *batchv1.Job {
	j.Status.StartTime = nil
	j.Annotations = map[string]string{rehearsal.ResumedAnnotation: resumed.Format(time.RFC3339)}
	return j
}

func ended(c batchv1.JobConditionType, reason, message string) batchv1.JobCondition {
	return batchv1.JobCondition{Type: c, Status: corev1.ConditionTrue, Reason: reason, Message: message}
}

type exit struct {
	container string
	code      int32
	reason    string
	message   string
}

func pod(j *batchv1.Job, n int, created time.Time, phase corev1.PodPhase, node string, exits ...exit) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: j.Name + "-" + strconv.Itoa(n), Namespace: j.Namespace, CreationTimestamp: metav1.NewTime(created), Labels: map[string]string{batchv1.ControllerUidLabel: string(j.UID)}},
		Spec:       corev1.PodSpec{NodeName: node},
		Status:     corev1.PodStatus{Phase: phase},
	}
	for _, e := range exits {
		status := corev1.ContainerStatus{Name: e.container, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: e.code, Reason: e.reason, Message: e.message}}}
		if e.container == "check" {
			p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, status)
		} else {
			p.Status.InitContainerStatuses = append(p.Status.InitContainerStatuses, status)
		}
	}
	return p
}

func held(p *corev1.Pod, container, reason, message string) *corev1.Pod {
	p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: container, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}})
	return p
}

func disrupted(p *corev1.Pod) *corev1.Pod {
	p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue})
	return p
}

func unscheduled(p *corev1.Pod) *corev1.Pod {
	p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: "0/3 nodes are available:\n3 Insufficient ephemeral-storage."})
	return p
}

var (
	installed = exit{"install", 0, "Completed", ""}
	fetched   = exit{"fetch", 0, "Completed", "restored on try 1, 0s after the first"}
	noStart   = exit{"check", 4, "Error", "the restored etcd ended: exit status 2: panic: freepages: failed to get all reachable pages"}
)

func TestTheAnswerOfAJob(t *testing.T) {
	started := now.Add(-10 * time.Minute)
	for _, c := range []struct {
		name      string
		job       *batchv1.Job
		pods      func(*batchv1.Job) []*corev1.Pod
		answer    rehearsal.Answer
		words     string
		suspended bool
		waiting   string
		wake      time.Duration
	}{
		{name: "a Job that completed", job: job("complete", started, ended(batchv1.JobComplete, "CompletionsReached", "")), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, started, corev1.PodSucceeded, "node-1", installed, fetched, exit{"check", 0, "Completed", "the mark came back at revision 412;\nthe restore's cleanup deletes 7 keys\n"})}
		}, answer: rehearsal.Proven, words: "the mark came back at revision 412; the restore's cleanup deletes 7 keys"},
		{name: "fetch ended with 3", job: job("nothing", started, ended(batchv1.JobFailed, "PodFailurePolicy", "Container fetch for pod team-a/nothing-0 failed with exit code 3 matching FailJob rule at index 0")), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, started, corev1.PodFailed, "node-1", installed, exit{"fetch", 3, "Error", "nothing is saved there: each of 20 tries in 9m30s ended with 0 and restored nothing"})}
		}, answer: rehearsal.Failed, words: "fetch: nothing is saved there: each of 20 tries in 9m30s ended with 0 and restored nothing"},
		{name: "a Job failed by its pod failure policy whose pod is gone", job: job("gone", started, ended(batchv1.JobFailed, "PodFailurePolicy", "Container check for pod team-a/gone-0 failed\nwith exit code 3 matching FailJob rule at index 0")), pods: func(*batchv1.Job) []*corev1.Pod { return nil },
			answer: rehearsal.Failed, words: "Container check for pod team-a/gone-0 failed with exit code 3 matching FailJob rule at index 0"},
		{name: "check ended with 3 before the Job controller saw it", job: job("lost", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, started, corev1.PodFailed, "node-1", installed, fetched, exit{"check", 3, "Error", "the mark did not come back"})}
		}, answer: rehearsal.Failed, words: "check: the mark did not come back", suspended: true},
		{name: "every attempt's etcd does not start", job: job("cut", started, ended(batchv1.JobFailed, "BackoffLimitExceeded", "Job has reached the specified backoff limit")), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{
				pod(j, 0, started, corev1.PodFailed, "node-1", installed, fetched, noStart),
				pod(j, 1, started.Add(time.Minute), corev1.PodFailed, "node-1", installed, fetched, noStart),
				pod(j, 2, started.Add(2*time.Minute), corev1.PodFailed, "node-1", installed, fetched, noStart),
			}
		}, answer: rehearsal.Failed, words: "the restored etcd does not start, in each of 3 attempts; the last: cut-2: check: the restored etcd ended"},
		{name: "a kill for memory among the attempts", job: job("memory", started, ended(batchv1.JobFailed, "BackoffLimitExceeded", "Job has reached the specified backoff limit")), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{
				pod(j, 0, started, corev1.PodFailed, "node-1", installed, fetched, noStart),
				pod(j, 1, started.Add(time.Minute), corev1.PodFailed, "node-1", installed, fetched, noStart),
				pod(j, 2, started.Add(2*time.Minute), corev1.PodFailed, "node-1", installed, fetched, exit{"check", 137, "OOMKilled", ""}),
			}
		}, answer: rehearsal.None, words: "the Job failed (BackoffLimitExceeded); its last pod: memory-2: check exited with code 137 (OOMKilled)"},
		{name: "a kill for memory of the copy's etcd alone", job: job("etcd-alone", started, ended(batchv1.JobFailed, "BackoffLimitExceeded", "Job has reached the specified backoff limit")), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, started, corev1.PodFailed, "node-1", installed, fetched, exit{"check", 1, "OOMKilled", "the restored etcd ended: signal: killed"})}
		}, answer: rehearsal.None, words: "the Job failed (BackoffLimitExceeded); its last pod: etcd-alone-0: check (OOMKilled): the restored etcd ended: signal: killed"},
		{name: "an attempt that a node dropped", job: job("dropped", started, ended(batchv1.JobFailed, "BackoffLimitExceeded", "Job has reached the specified backoff limit")), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{
				pod(j, 0, started, corev1.PodFailed, "node-1", installed, fetched, noStart),
				disrupted(pod(j, 1, started.Add(time.Minute), corev1.PodFailed, "node-2", installed, fetched, noStart)),
				pod(j, 2, started.Add(2*time.Minute), corev1.PodFailed, "node-1", installed, fetched, noStart),
			}
		}, answer: rehearsal.None, words: "the Job failed (BackoffLimitExceeded)"},
		{name: "a store that is away", job: job("away", started, ended(batchv1.JobFailed, "BackoffLimitExceeded", "Job has reached\nthe specified backoff limit")), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, started, corev1.PodFailed, "node-1", installed, exit{"fetch", 1, "Error", "20 tries in 9m30s restored nothing; the last: Get \"https://s3.example/set?X-Amz-Signature=0123\":\nconnection refused"})}
		}, answer: rehearsal.None, words: `the Job failed (BackoffLimitExceeded); its last pod: away-0: fetch: 20 tries in 9m30s restored nothing; the last: Get "https://s3.example/set": connection refused`},
		{name: "a pod that its node evicted", job: job("evicted", started, ended(batchv1.JobFailed, "BackoffLimitExceeded", "Job has reached the specified backoff limit")), pods: func(j *batchv1.Job) []*corev1.Pod {
			p := pod(j, 0, started, corev1.PodFailed, "node-1", installed)
			p.Status.Reason, p.Status.Message = "Evicted", "The node was low on resource: ephemeral-storage.\nContainer fetch was using 9Gi."
			return []*corev1.Pod{p}
		}, answer: rehearsal.None, words: "its last pod: evicted-0: Evicted: The node was low on resource: ephemeral-storage. Container fetch was using 9Gi."},
		{name: "a Job past its deadline that Kubernetes did not end", job: job("late", now.Add(-rehearsal.Deadline-time.Minute)), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, now.Add(-rehearsal.Deadline), corev1.PodRunning, "node-1")}
		}, answer: rehearsal.None, words: "the Job ran for 61m, past its deadline of 60m", suspended: true},
		{name: "a pod that found no node", job: job("nowhere", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{unscheduled(pod(j, 0, now.Add(-rehearsal.NoNodeWithin), corev1.PodPending, ""))}
		}, answer: rehearsal.None, words: "pod nowhere-0 found no node within 5m: Unschedulable: 0/3 nodes are available: 3 Insufficient ephemeral-storage.", suspended: true},
		{name: "a pod that waits for a node", job: job("waits", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{unscheduled(pod(j, 0, now.Add(-time.Minute), corev1.PodPending, ""))}
		}, waiting: "a node for pod waits-0: Unschedulable: 0/3 nodes are available: 3 Insufficient ephemeral-storage.", wake: 4 * time.Minute},
		{name: "a pod that the scheduler has not looked at", job: job("new", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, now, corev1.PodPending, "")}
		}, waiting: "a node for pod new-0", wake: 5 * time.Second},
		{name: "a Job past its deadline without pods", job: job("deadline", started, ended(batchv1.JobFailed, "DeadlineExceeded", "Job was active longer than specified deadline")), pods: func(*batchv1.Job) []*corev1.Pod { return nil },
			answer: rehearsal.None, words: "the Job failed (DeadlineExceeded), and none of its pods says why"},
		{name: "a Job whose dropped pod waits for its replacement", job: job("dropped-pod", started), pods: func(*batchv1.Job) []*corev1.Pod { return nil },
			waiting: "a pod: see the Job's events", wake: 50 * time.Minute},
		{name: "a Job whose pod failed, without another yet", job: job("again", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, started, corev1.PodFailed, "node-1", installed, exit{"fetch", 1, "Error", ""})}
		}, waiting: "its next pod or its end: see the Job's events", wake: 50 * time.Minute},
		{name: "a Job resumed after it waited for a place, not started yet", job: notStarted(job("waited", now.Add(-rehearsal.Deadline-time.Minute)), now.Add(-rehearsal.NoStartWithin+time.Second)), pods: func(*batchv1.Job) []*corev1.Pod { return nil },
			waiting: "the Job controller to start it", wake: 5 * time.Second},
		{name: "a Job that the Job controller does not start", job: notStarted(job("ignored", started), now.Add(-rehearsal.NoStartWithin)), pods: func(*batchv1.Job) []*corev1.Pod { return nil },
			answer: rehearsal.None, words: "the Job controller did not start the Job within 5m", suspended: true},
		{name: "a pod that runs", job: job("runs", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{pod(j, 0, started, corev1.PodRunning, "node-1", installed)}
		}, waiting: "the answer of pod runs-0", wake: 50 * time.Minute},
		{name: "a pod with a container whose turn comes", job: job("turn", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{held(pod(j, 0, started, corev1.PodPending, "node-1", installed), "check", "PodInitializing", "")}
		}, waiting: "the answer of pod turn-0", wake: 5 * time.Minute},
		{name: "a pod with an image that is not there", job: job("image", started), pods: func(j *batchv1.Job) []*corev1.Pod {
			return []*corev1.Pod{held(pod(j, 0, started, corev1.PodPending, "node-1", installed, fetched), "check", "ImagePullBackOff", `Back-off pulling image "etcd"`)}
		}, waiting: `the answer of pod image-0, whose container check waits: ImagePullBackOff: Back-off pulling image "etcd"`, wake: 5 * time.Minute},
	} {
		t.Run(c.name, func(t *testing.T) {
			objects := []client.Object{c.job}
			for _, p := range c.pods(c.job) {
				objects = append(objects, p)
			}
			cl := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(objects...).Build()
			read := &batchv1.Job{}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(c.job), read); err != nil {
				t.Fatal(err)
			}

			state, waiting, wake, err := rehearsal.Judge(t.Context(), cl, cl, now, "lodia/backup", read)

			if err != nil {
				t.Fatal(err)
			}
			if state.Answer != c.answer || !strings.Contains(state.Words, c.words) || waiting != c.waiting || wake != c.wake {
				t.Errorf("the answer is %q with %q, waiting for %q for %s; want %q with words with %q, waiting for %q for %s", state.Answer, state.Words, waiting, wake, c.answer, c.words, c.waiting, c.wake)
			}
			written := &batchv1.Job{}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(c.job), written); err != nil {
				t.Fatal(err)
			}
			if got := rehearsal.Of(written); got != state {
				t.Errorf("the Job holds the answer %+v, want %+v", got, state)
			}
			if suspended := ptr.Deref(written.Spec.Suspend, false); suspended != c.suspended {
				t.Errorf("the Job is suspended %t, want %t", suspended, c.suspended)
			}
		})
	}
}

func TestAnAnswerIsReadOnce(t *testing.T) {
	answered := job("answered", now.Add(-time.Hour), ended(batchv1.JobFailed, "BackoffLimitExceeded", ""))
	answered.Annotations = map[string]string{
		rehearsal.AnswerAnnotation:   string(rehearsal.None),
		rehearsal.AnsweredAnnotation: now.Add(-time.Minute).Format(time.RFC3339),
		rehearsal.WordsAnnotation:    "the Job failed",
	}
	cl := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(answered, pod(answered, 0, now.Add(-time.Hour), corev1.PodFailed, "node-1", exit{"check", 3, "Error", "lost"})).Build()

	state, _, _, err := rehearsal.Judge(t.Context(), cl, cl, now, "lodia/backup", answered)

	if want := (rehearsal.State{Answer: rehearsal.None, At: now.Add(-time.Minute), Words: "the Job failed"}); err != nil || state != want {
		t.Errorf("Judge gave %+v, %v; want the answer written, %+v", state, err, want)
	}
}
