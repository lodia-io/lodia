// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/testenv"
)

func (s *source) copied(t *testing.T, r *datastore.BackupReconciler, name string) *lodiav1alpha1.Backup {
	t.Helper()
	createBackup(t, s.ns, name, nil)
	backup := passes(t, r, s.ns, name, sealed)
	finishFlush(t, s.ns, task(backup.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	passes(t, r, s.ns, name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, ""))
	finishCopy(t, s.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	return backup
}

func (s *source) rehearsing(t *testing.T, r *datastore.BackupReconciler, name string) (*lodiav1alpha1.Backup, *batchv1.Job) {
	t.Helper()
	backup := s.copied(t, r, name)
	passes(t, r, s.ns, name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
	startJob(t, getJob(t, s.ns, backup.UID), time.Now())
	passes(t, r, s.ns, name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for a pod"))
	return getBackup(t, s.ns, name), getJob(t, s.ns, backup.UID)
}

func startJob(t *testing.T, job *batchv1.Job, at time.Time) {
	t.Helper()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &batchv1.Job{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(job), current); err != nil {
			return err
		}
		current.Status.StartTime = new(metav1.NewTime(at.Truncate(time.Second)))
		return k8s.Status().Update(t.Context(), current)
	}); err != nil {
		t.Fatal(err)
	}
}

func later(r *datastore.BackupReconciler, by time.Duration) *clocktesting.FakePassiveClock {
	now := clocktesting.NewFakePassiveClock(time.Now().Add(by))
	r.Clock = now
	return now
}

func TestEachAnswerOfTheRehearsal(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	destination := func(b *lodiav1alpha1.Backup) string {
		return "lodia-backups/" + b.Status.Snapshots.Prefix
	}

	t.Run("failed", func(t *testing.T) {
		backup, job := src.rehearsing(t, r, "failed")
		endJob(t, job, batchv1.JobFailed, podEnd{"check", 3, "the mark /lodia.io/backups/x did not come back: the copy ends at revision 412"})
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf(
			"Job %s failed on the copy at %s: check: the mark /lodia.io/backups/x did not come back: the copy ends at revision 412; create another Backup", job.Name, destination(backup))))
		unmoved(t, r, src.ns, backup.Name)
	})
	t.Run("failed, and a crash after its answer", func(t *testing.T) {
		backup, job := src.rehearsing(t, r, "failed-crash")
		endJob(t, job, batchv1.JobFailed, podEnd{"fetch", 3, "nothing is saved there"})
		if state, _, _, err := rehearsal.Judge(t.Context(), k8s, k8s, time.Now(), datastore.BackupFieldManager, getJob(t, src.ns, backup.UID)); err != nil || state.Answer != rehearsal.Failed {
			t.Fatalf("the answer is %+v, %v; want failed", state, err)
		}
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, ": fetch: nothing is saved there; create another Backup"))
	})
	t.Run("none, and another later", func(t *testing.T) {
		r := src.reconciler(cached)
		now := later(r, time.Minute)
		backup, job := src.rehearsing(t, r, "none")
		endJob(t, job, batchv1.JobFailed, podEnd{"fetch", 1, "20 tries in 9m30s restored nothing; the last: dial tcp: connection refused"})
		judged, err := reconcileBackup(r, src.ns, backup.Name)
		if err != nil {
			t.Fatal(err)
		}
		answered := rehearsal.Of(getJob(t, src.ns, backup.UID))
		next := answered.At.Add(min(time.Hour, answered.At.Sub(backup.Status.StartTime.Time)))
		if want := max(time.Second, next.Sub(now.Now())); answered.Answer != rehearsal.None || judged.RequeueAfter != want {
			t.Errorf("the pass that answered %q returned %+v, want a requeue in %s, at the next rehearsal", answered.Answer, judged, want)
		}
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing,
			"ended without an answer: the Job failed (BackoffLimitExceeded); its last pod: "+job.Name+"-0: fetch: 20 tries in 9m30s restored nothing; the last: dial tcp: connection refused; the next rehearsal starts at "+next.UTC().Format(time.RFC3339)))
		now.SetTime(next.Add(-time.Second))
		if waiting, err := reconcileBackup(r, src.ns, backup.Name); err != nil || waiting.RequeueAfter != time.Second {
			t.Fatalf("a pass a second before the next rehearsal returned %+v, %v; want a requeue in 1s", waiting, err)
		}
		if again := getJob(t, src.ns, backup.UID); again == nil || again.UID != job.UID {
			t.Fatal("the Job without an answer was replaced before its wait ended")
		}
		now.SetTime(next)
		passes(t, r, src.ns, backup.Name, func(*lodiav1alpha1.Backup) error {
			if again := getJob(t, src.ns, backup.UID); again == nil || again.UID == job.UID || ptr.Deref(again.Spec.Suspend, true) {
				return fmt.Errorf("the Job is %v, want another, resumed", again)
			}
			return nil
		})
	})
	t.Run("none, two hours after its start", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, _ := src.rehearsing(t, r, "late-none")
		later(r, 0).SetTime(backup.Status.StartTime.Add(2 * time.Hour))
		for _, what := range []string{"the pass that answered none", "a pass in the wait after it"} {
			if result, err := reconcileBackup(r, src.ns, backup.Name); err != nil || result.RequeueAfter != time.Hour {
				t.Errorf("%s two hours after the start returned %+v, %v; want the next rehearsal in an hour", what, result, err)
			}
		}
	})
	t.Run("a pod that finds no node", func(t *testing.T) {
		r := src.reconciler(cached)
		now := later(r, 0)
		backup, job := src.rehearsing(t, r, "nowhere")
		create(t, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-0", Namespace: src.ns, Labels: map[string]string{batchv1.ControllerUidLabel: string(job.UID)}},
			Spec:       corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "check", Image: "etcd"}}},
		})
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for a node for pod "+job.Name+"-0"))
		pod := &corev1.Pod{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: job.Name + "-0"}, pod); err != nil {
			t.Fatal(err)
		}
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: "0/3 nodes are available: 3 Insufficient cpu."}}
		if err := k8s.Status().Update(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		const full = ": Unschedulable: 0/3 nodes are available: 3 Insufficient cpu."
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for a node for pod "+job.Name+"-0"+full))
		if result, err := reconcileBackup(r, src.ns, backup.Name); err != nil || result.RequeueAfter != pod.CreationTimestamp.Add(rehearsal.NoNodeWithin).Sub(now.Now()) {
			t.Errorf("a pass beside a pod without a node returned %+v, %v; want a requeue when it has waited %s", result, err, rehearsal.NoNodeWithin)
		}
		now.SetTime(time.Now().Add(rehearsal.NoNodeWithin))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing,
			fmt.Sprintf("Job %s ended without an answer: pod %s-0 found no node within 5m", job.Name, job.Name)+full))
		if again := getJob(t, src.ns, backup.UID); !ptr.Deref(again.Spec.Suspend, false) || rehearsal.Of(again).Answer != rehearsal.None {
			t.Errorf("the Job is suspended %v with the answer %q, want suspended with none", again.Spec.Suspend, rehearsal.Of(again).Answer)
		}
	})
}

func TestTheWaitAfterNoAnswerEndsOnceTheSourceIsGone(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	later(r, time.Minute)
	backup, job := src.rehearsing(t, r, "gone-none")
	endJob(t, job, batchv1.JobFailed, podEnd{"fetch", 1, "20 tries in 9m30s restored nothing"})
	passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "; the next rehearsal starts at "))
	deleteSource(t, src.ns)

	passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "and not rehearsed: ControlPlane src is being deleted"))
}

func TestARehearsalWaitsForAPlace(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	r.Places = &rehearsal.Places{Max: 1}
	_, running := src.rehearsing(t, r, "first")
	waiting := src.copied(t, r, "second")
	passes(t, r, src.ns, waiting.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing,
		fmt.Sprintf("Job %s waits for a place: 1 rehearsals of restores run, and fleet.maxConcurrentRestoreRehearsals is 1", task(waiting.UID))))
	if result, err := reconcileBackup(r, src.ns, waiting.Name); err != nil || result.RequeueAfter != time.Minute {
		t.Fatalf("a pass that waits for a place returned %+v, %v; want a requeue in a minute", result, err)
	}
	if job := getJob(t, src.ns, waiting.UID); !ptr.Deref(job.Spec.Suspend, false) {
		t.Fatal("a Job was resumed past the most that may run")
	}
	endJob(t, running, batchv1.JobComplete, podEnd{"check", 0, "the mark came back"})
	passes(t, r, src.ns, "first", readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "restored by Job"))
	passes(t, r, src.ns, waiting.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
}

func TestTheFirstPassOfADeletedBackupDeletesItsJob(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	backup, job := src.rehearsing(t, r, "deleted")
	if err := k8s.Delete(t.Context(), backup); err != nil {
		t.Fatal(err)
	}

	if _, err := reconcileBackup(r, src.ns, backup.Name); err != nil {
		t.Fatal(err)
	}

	if again := getJob(t, src.ns, backup.UID); again != nil && again.UID == job.UID && again.DeletionTimestamp.IsZero() {
		t.Errorf("Job %s of a deleted Backup is left, holding its place", job.Name)
	}
}

func TestWithRehearsalsOffACopyIsReadyAndSaysSo(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	r.Places = &rehearsal.Places{Max: 0}
	backup := src.copied(t, r, "off")
	done := passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "and not rehearsed: fleet.maxConcurrentRestoreRehearsals is 0; start a ControlPlane from it"))
	if getJob(t, src.ns, backup.UID) != nil || done.Status.CompletionTime == nil {
		t.Fatalf("with rehearsals off the Backup has a Job %v and completionTime %v; want none, and the time", getJob(t, src.ns, backup.UID), done.Status.CompletionTime)
	}
}

func TestADayAfterItsStartABackupEnds(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	t.Run("without its copy", func(t *testing.T) {
		r := src.reconciler(cached)
		created := createBackup(t, src.ns, "no-copy", nil)
		passes(t, r, src.ns, created.Name, sealed)
		backup := passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "is not admitted yet"))
		now := later(r, 0)
		now.SetTime(backup.Status.StartTime.Add(23 * time.Hour))
		if result, err := reconcileBackup(r, src.ns, created.Name); err != nil || result.RequeueAfter != time.Hour+time.Second {
			t.Errorf("a pass an hour before the day returned %+v, %v; want a requeue at the day", result, err)
		}
		now.SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "not copied within a day: the seal is in src's etcd; EtcdOpsTask "))
		unmoved(t, r, src.ns, created.Name)
	})
	t.Run("whose seal's etcd does not answer", func(t *testing.T) {
		r := src.reconciler(cached)
		r.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
			return nil, errors.New("dial tcp 10.0.0.9:2379: connect: connection refused")
		}
		created := createBackup(t, src.ns, "unanswered-seal", nil)
		backup := passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of src"))
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, created.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed,
			"not copied within a day: connect to Etcd src-etcd: dial tcp 10.0.0.9:2379: connect: connection refused; create another Backup"))
		unmoved(t, r, src.ns, created.Name)
	})
	t.Run("without its copy, and a source that cannot be read", func(t *testing.T) {
		r := src.reconciler(cached)
		backup := src.toCopy(t, r)
		r.Reader = unreadableSecret{Reader: r.Reader, name: lodiav1alpha1.EtcdBackupSecret.Name(sourceName)}
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, fmt.Sprintf("not copied within a day: read Secret src-etcd-backup: %v; create another Backup", errUnreadable)))
	})
	t.Run("whose source is being deleted", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		createBackup(t, src.ns, "b", nil)
		backup := passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of src"))
		deleteSource(t, src.ns)
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		const want = "not copied within a day: ControlPlane src is being deleted"
		ended := passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, want))
		if ready := meta.FindStatusCondition(ended.Status.Conditions, lodiav1alpha1.ConditionReady); ready.Message != want {
			t.Errorf("Ready says %q, want %q", ready.Message, want)
		}
	})
	t.Run("beside keys that it does not control", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		create(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "b.encryption-config", Namespace: src.ns}})
		backup := src.toCopy(t, r)
		finishCopy(t, src.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed,
			"not copied within a day: Secret b.encryption-config is not this Backup's (it has no controller); create another Backup"))
	})
	t.Run("with its copy", func(t *testing.T) {
		r := src.reconciler(cached)
		backup := src.copied(t, r, "unanswered")
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
		job := getJob(t, src.ns, backup.UID)
		now := later(r, 0)
		now.SetTime(getBackup(t, src.ns, backup.Name).Status.StartTime.Add(24 * time.Hour))
		startJob(t, job, now.Now().Add(-time.Minute))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "and not rehearsed: no rehearsal answered within a day"))
		passes(t, r, src.ns, backup.Name, func(*lodiav1alpha1.Backup) error {
			if again := getJob(t, src.ns, backup.UID); again != nil && again.UID == job.UID && again.DeletionTimestamp.IsZero() {
				return fmt.Errorf("the Job %s is left", job.Name)
			}
			return nil
		})
	})
	t.Run("with its copy, a minute before its day", func(t *testing.T) {
		r := src.reconciler(cached)
		backup := src.copied(t, r, "last-minute")
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
		job := getJob(t, src.ns, backup.UID)
		now := later(r, 0)
		now.SetTime(getBackup(t, src.ns, backup.Name).Status.StartTime.Add(24*time.Hour - time.Minute))
		startJob(t, job, now.Now().Add(-time.Minute))
		requeuedAtTheDay := func(what string) {
			t.Helper()
			if result, err := reconcileBackup(r, src.ns, backup.Name); err != nil || result.RequeueAfter != time.Minute {
				t.Errorf("%s a minute before the day returned %+v, %v; want a requeue at the day", what, result, err)
			}
		}
		requeuedAtTheDay("a pass beside a running Job")
		endJob(t, job, batchv1.JobFailed, podEnd{"fetch", 1, "20 tries in 9m30s restored nothing"})
		requeuedAtTheDay("the pass that answered none")
		requeuedAtTheDay("a pass in the wait after none")
	})
	t.Run("with its copy, and a Job that cannot be judged", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "unjudged")
		r.Reader = unlistedPods{r.Reader}
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted,
			fmt.Sprintf("and not rehearsed: no rehearsal answered within a day: list the pods of Job %s: %v", job.Name, errUnlisted)))
	})
	t.Run("with its copy, and a Job answered none", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "answered-none")
		endJob(t, job, batchv1.JobFailed, podEnd{"fetch", 1, "20 tries in 9m30s restored nothing"})
		answered(t, src.ns, backup.UID, rehearsal.None)
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted,
			"and not rehearsed: no rehearsal answered within a day; the last: the Job failed (BackoffLimitExceeded)"))
	})
	t.Run("with its copy, and a running Job that cannot be read", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "unread")
		cachedAnswer(t, job, "")
		r.Reader = unreadableJobs{r.Reader}
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted,
			fmt.Sprintf("and not rehearsed: no rehearsal answered within a day: read Job %s: %v", job.Name, errJobUnread)))
	})
	t.Run("with its copy, and a Job answered none that cannot be read", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "unread-none")
		endJob(t, job, batchv1.JobFailed, podEnd{"fetch", 1, "20 tries in 9m30s restored nothing"})
		answered(t, src.ns, backup.UID, rehearsal.None)
		cachedAnswer(t, job, rehearsal.None)
		r.Reader = unreadableJobs{r.Reader}
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted,
			fmt.Sprintf("and not rehearsed: no rehearsal answered within a day: read Job %s: %v", job.Name, errJobUnread)))
	})
	t.Run("with its copy, and a Job that waits for a place", func(t *testing.T) {
		src := newSource(t, nil, nil)
		r := src.reconciler(cached)
		r.Places = &rehearsal.Places{Max: 1}
		src.rehearsing(t, r, "holder")
		waiting := src.copied(t, r, "waiter")
		passes(t, r, src.ns, waiting.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for a place"))
		later(r, 0).SetTime(getBackup(t, src.ns, waiting.Name).Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, waiting.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "and not rehearsed: no rehearsal answered within a day"))
	})
}

type unreadableJobs struct {
	client.Reader
}

var errJobUnread = errors.New("injected: the Job cannot be read")

func (r unreadableJobs) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*batchv1.Job); ok {
		return errJobUnread
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestPastTheDayAnAnswerThatIsThereWins(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	t.Run("failed, on a Job that cannot be read live", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "failed-unread")
		endJob(t, job, batchv1.JobFailed, podEnd{"check", 3, "the mark did not come back"})
		answered(t, src.ns, backup.UID, rehearsal.Failed)
		cachedAnswer(t, job, rehearsal.Failed)
		r.Reader = unreadableJobs{r.Reader}
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the mark did not come back; create another Backup"))
	})
	t.Run("proven, on a Job that cannot be read live", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "proven-unread")
		endJob(t, job, batchv1.JobComplete, podEnd{"check", 0, "the mark came back"})
		answered(t, src.ns, backup.UID, rehearsal.Proven)
		cachedAnswer(t, job, rehearsal.Proven)
		r.Reader = unreadableJobs{r.Reader}
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "restored by Job "+job.Name+": the mark came back"))
	})
	t.Run("failed, whose answer's write conflicts", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "failed-conflict")
		endJob(t, job, batchv1.JobFailed, podEnd{"check", 3, "the mark did not come back"})
		conflicting := src.reconciler(unpatchedJobs{cached, errJobChanged})
		later(conflicting, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))

		result, err := reconcileBackup(conflicting, src.ns, backup.Name)

		if err != nil || result != (reconcile.Result{RequeueAfter: time.Second}) {
			t.Fatalf("a pass whose answer conflicted returned %+v, %v; want a requeue in a second", result, err)
		}
		if ready := meta.FindStatusCondition(getBackup(t, src.ns, backup.Name).Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || ready.Reason != lodiav1alpha1.ReasonRehearsing {
			t.Fatalf("Ready after an answer that conflicted is %+v, want it Rehearsing still", ready)
		}
		later(r, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the mark did not come back; create another Backup"))
	})
}

type unlistedPods struct {
	client.Reader
}

func (r unlistedPods) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		return errUnlisted
	}
	return r.Reader.List(ctx, list, opts...)
}

type laggingJob struct {
	client.Client
	job *batchv1.Job
}

func (c laggingJob) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if job, ok := obj.(*batchv1.Job); ok && key == client.ObjectKeyFromObject(c.job) {
		c.job.DeepCopyInto(job)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func answered(t *testing.T, ns string, uid types.UID, want rehearsal.Answer) {
	t.Helper()
	if state, _, _, err := rehearsal.Judge(t.Context(), k8s, k8s, time.Now(), datastore.BackupFieldManager, getJob(t, ns, uid)); err != nil || state.Answer != want {
		t.Fatalf("the answer is %+v, %v; want %s", state, err, want)
	}
}

func TestTheJobIsReadLiveAndBeforeTheSource(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	unreadable := func(r *datastore.BackupReconciler) *datastore.BackupReconciler {
		r.Reader = unreadableSecret{Reader: r.Reader, name: lodiav1alpha1.EtcdBackupSecret.Name(sourceName)}
		return r
	}
	t.Run("failed, past the day, with the source unreadable", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "failed-unreadable")
		endJob(t, job, batchv1.JobFailed, podEnd{"check", 3, "the mark did not come back"})
		answered(t, src.ns, backup.UID, rehearsal.Failed)
		later(unreadable(r), 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the mark did not come back; create another Backup"))
	})
	t.Run("completed, before the day, with the source unreadable", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "completed-unreadable")
		endJob(t, job, batchv1.JobComplete, podEnd{"check", 0, "the mark came back"})
		passes(t, unreadable(r), src.ns, backup.Name, readyIs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "restored by Job "+job.Name+": the mark came back"))
	})
	t.Run("failed, past the day, behind a cache that has not seen the resume", func(t *testing.T) {
		r := src.reconciler(cached)
		backup, job := src.rehearsing(t, r, "failed-lagging")
		endJob(t, job, batchv1.JobFailed, podEnd{"check", 3, "the mark did not come back"})
		answered(t, src.ns, backup.UID, rehearsal.Failed)
		stale := job.DeepCopy()
		stale.Annotations, stale.Spec.Suspend = nil, new(true)
		lagging := src.reconciler(laggingJob{Client: cached, job: stale})
		later(lagging, 0).SetTime(backup.Status.StartTime.Add(24 * time.Hour))
		passes(t, lagging, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the mark did not come back; create another Backup"))
	})
}

func TestAResumeThatConflictsIsTriedAgainInASecond(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(unpatchedJobs{cached, errJobChanged})
	backup := src.copied(t, r, "b")
	testenv.Eventually(t, func() error {
		result, err := reconcileBackup(r, src.ns, backup.Name)
		if err != nil {
			return err
		}
		if job := getJob(t, src.ns, backup.UID); job == nil || result != (reconcile.Result{RequeueAfter: time.Second}) {
			return fmt.Errorf("a pass over a Job %v returned %+v; want a requeue in a second", job != nil, result)
		}
		return nil
	})
	if ready := meta.FindStatusCondition(getBackup(t, src.ns, backup.Name).Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || strings.Contains(ready.Message, "waits for a place") {
		t.Errorf("Ready after a resume that conflicted is %+v, want no wait for a place", ready)
	}
}

type unpatchedJobs struct {
	client.Client
	err error
}

var errJobChanged = apierrors.NewConflict(batchv1.Resource("jobs"), "changed", errors.New("injected: the Job changed"))

func (c unpatchedJobs) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*batchv1.Job); ok {
		return c.err
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestAWriteOfAJobThatAWebhookDeniesWithTheCodeOfAConflictIsQuoted(t *testing.T) {
	t.Parallel()
	denied := apierrors.NewConflict(batchv1.Resource("jobs"), "denied", nil)
	denied.ErrStatus.Message = `admission webhook "probe.lodia.io" denied the request: injected`
	failed := func(step string) string {
		return "the next step failed and is tried again: " + step + ": " + denied.Error()
	}
	src := newSource(t, nil, nil)
	r, denying := src.reconciler(cached), src.reconciler(unpatchedJobs{cached, denied})
	t.Run("the resume of a Backup's", func(t *testing.T) {
		backup := src.copied(t, r, "resumed")
		testenv.Eventually(t, func() error {
			if _, err := reconcileBackup(denying, src.ns, backup.Name); !errors.Is(err, denied) {
				return fmt.Errorf("the pass returned %s, want the denial", fmt.Sprint(err))
			}
			return nil
		})
		if err := readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, failed("resume Job "+task(backup.UID)))(getBackup(t, src.ns, backup.Name)); err != nil {
			t.Error(err)
		}
	})
	t.Run("the answer of a Backup's", func(t *testing.T) {
		backup, job := src.rehearsing(t, r, "answered")
		endJob(t, job, batchv1.JobComplete, podEnd{"check", 0, "the mark came back"})
		if _, err := reconcileBackup(denying, src.ns, backup.Name); !errors.Is(err, denied) {
			t.Errorf("the pass returned %v, want the denial", err)
		}
		if err := readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, failed("write the answer on Job "+job.Name))(getBackup(t, src.ns, backup.Name)); err != nil {
			t.Error(err)
		}
	})
	t.Run("the mark of a ControlPlane's", func(t *testing.T) {
		d := newDaily(t, nil)
		d.save(t)
		mustPass(t, d.r, d.ns, sourceName)
		denying := like(d.r)
		denying.Client = unpatchedJobs{d.r.Client, denied}
		if _, err := passOf(t, denying, d.ns, sourceName); !errors.Is(err, denied) {
			t.Errorf("the pass returned %v, want the denial", err)
		}
		d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, failed("write the mark's time on Job "+d.only(t).Name))
	})
}

func setAPIServers(t *testing.T, ns, cp, version string) {
	t.Helper()
	current := getControlPlane(t, ns, cp)
	patch := client.MergeFrom(current.DeepCopy())
	if current.Status.Components == nil {
		current.Status.Components = &lodiav1alpha1.ComponentsStatus{}
	}
	current.Status.Components.APIServer.Version = version
	current.Status.Components.APIServer.DesiredReplicas, current.Status.Components.APIServer.ReadyReplicas = new(int32(1)), new(int32(1))
	if err := k8s.Status().Patch(t.Context(), current, patch); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		seen := &lodiav1alpha1.ControlPlane{}
		if err := cached.Get(t.Context(), client.ObjectKeyFromObject(current), seen); err != nil {
			return err
		}
		if seen.Status.Components == nil || seen.Status.Components.APIServer.Version != version {
			return fmt.Errorf("the cache shows the API servers at %+v, want %s", seen.Status.Components, version)
		}
		return nil
	})
}

func TestABackupStartsOnceItsMembersSaveWhereTheEtcdNamesAndItsAPIServersRunTheTarget(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	takeAway(t, src.ns, sourceName)
	r := src.reconciler(cached)
	old := getEtcd(t, src.ns, sourceName)
	old.Spec.Backup.Store.Prefix = "prod/elsewhere"
	if err := druidtest.RunMembers(t.Context(), k8s, old, true); err != nil {
		t.Fatal(err)
	}
	createBackup(t, src.ns, "b", nil)
	blind := src.reconciler(cached)
	blind.Reader = unlistedPods{blind.Reader}
	testenv.Eventually(t, func() error {
		if _, err := reconcileBackup(blind, src.ns, "b"); !errors.Is(err, errUnlisted) {
			return fmt.Errorf("a pass that cannot list the members returned %s, want its error", fmt.Sprint(err))
		}
		return nil
	})
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore,
		"the members save elsewhere than the store that the Backup records: member src-etcd-0 saves to S3 https://s3.example.test lodia-backups/prod/elsewhere"))
	runMembers(t, src.ns, sourceName, true)
	setAPIServers(t, src.ns, sourceName, "v1.37.9")
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer, "the API servers of src run v1.37.9, not v1.38.1 yet; the Backup starts once they do"))
	if getBackup(t, src.ns, "b").Status.StartTime != nil {
		t.Fatal("a Backup started while its members or API servers were elsewhere")
	}
	setAPIServers(t, src.ns, sourceName, "v1.38.0")
	started := passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of src"))
	if started.Status.KubernetesVersion != "v1.38.0" {
		t.Errorf("status.kubernetesVersion is %q, want the API servers' v1.38.0", started.Status.KubernetesVersion)
	}
	setAPIServers(t, src.ns, sourceName, "")
	createBackup(t, src.ns, "c", nil)
	if started := passes(t, r, src.ns, "c", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotting, "writing its seal into the etcd of src")); started.Status.KubernetesVersion != "v1.38.1" {
		t.Errorf("with no version from the API servers status.kubernetesVersion is %q, want the target's v1.38.1", started.Status.KubernetesVersion)
	}
}

func TestTheSourceAfterTheCopy(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		keys   bool
		change func(t *testing.T, ns string)
		status metav1.ConditionStatus
		reason string
		words  string
	}{
		{name: "deleted before its keys", change: deleteSource, status: metav1.ConditionFalse, reason: lodiav1alpha1.ReasonFailed,
			words: "ControlPlane src is being deleted, and the copy may hold none of its data"},
		{name: "its store dropped before its keys", change: dropStore, status: metav1.ConditionFalse, reason: lodiav1alpha1.ReasonNoBackupStore,
			words: "has no backup store"},
		{name: "upgraded before its keys", change: upgradeSource, status: metav1.ConditionFalse, reason: lodiav1alpha1.ReasonFailed,
			words: "ControlPlane src began to move from v1.38.1 to v1.39.0 while the Backup was taken, and the copy may hold either minor's data; create another Backup"},
		{name: "deleted after its keys", keys: true, change: deleteSource, status: metav1.ConditionTrue, reason: lodiav1alpha1.ReasonCompleted,
			words: "and not rehearsed: ControlPlane src is being deleted"},
		{name: "gone after its keys", keys: true, change: func(t *testing.T, ns string) { removeSource(t, ns) }, status: metav1.ConditionTrue, reason: lodiav1alpha1.ReasonCompleted,
			words: "and not rehearsed: no ControlPlane src;"},
		{name: "created again after its keys", keys: true, change: replaceSource, status: metav1.ConditionTrue, reason: lodiav1alpha1.ReasonCompleted,
			words: "and not rehearsed: ControlPlane src is a new one (UID "},
		{name: "moved after its keys", keys: true, change: func(t *testing.T, ns string) { moveStore(t, ns, "other-bucket", "moved") }, status: metav1.ConditionTrue, reason: lodiav1alpha1.ReasonCompleted,
			words: "and not rehearsed: the source's store moved from S3 https://s3.example.test lodia-backups/prod/"},
		{name: "upgraded after its keys", keys: true, change: upgradeSource, status: metav1.ConditionUnknown, reason: lodiav1alpha1.ReasonRehearsing,
			words: "waits for the Job controller to start it"},
		{name: "its store dropped after its keys", keys: true, change: dropStore, status: metav1.ConditionTrue, reason: lodiav1alpha1.ReasonCompleted,
			words: "to none, and its credentials may not read the copy"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			src := newSource(t, nil, nil)
			r := src.reconciler(cached)
			backup := src.copied(t, r, "b")
			if c.keys {
				withoutJob := src.reconciler(cached)
				withoutJob.Reader = withoutStatefulSets{withoutJob.Reader}
				passes(t, withoutJob, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the StatefulSet of Etcd src-etcd"))
			}
			c.change(t, src.ns)
			passes(t, r, src.ns, backup.Name, readyIs(c.status, c.reason, c.words))
		})
	}
}

func TestAReadErrorAfterTheKeysEndsThePassAndIsToldUnderTheReasonThatStands(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, secret string
		deleting     bool
	}{
		{"the keys, beside a source being deleted", "b.encryption-config", true},
		{"the store's Secret", lodiav1alpha1.EtcdBackupSecret.Name(sourceName), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			src := newSource(t, nil, nil)
			backup := src.copied(t, src.reconciler(cached), "b")
			withoutJob := src.reconciler(cached)
			withoutJob.Reader = withoutStatefulSets{withoutJob.Reader}
			passes(t, withoutJob, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the StatefulSet of Etcd src-etcd"))
			if c.deleting {
				deleteSource(t, src.ns)
			}
			blind := src.reconciler(cached)
			blind.Reader = unreadableSecret{Reader: blind.Reader, name: c.secret}

			if _, err := reconcileBackup(blind, src.ns, backup.Name); !errors.Is(err, errUnreadable) {
				t.Errorf("a pass that cannot read %s returned %v, want its error", c.secret, err)
			}
			told := getBackup(t, src.ns, backup.Name)
			if err := readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "the next step failed and is tried again: read Secret "+c.secret+": "+errUnreadable.Error())(told); err != nil {
				t.Error(err)
			}
			if _, err := reconcileBackup(blind, src.ns, backup.Name); !errors.Is(err, errUnreadable) {
				t.Errorf("the next pass that cannot read %s returned %v, want its error", c.secret, err)
			}
			if again := getBackup(t, src.ns, backup.Name); again.ResourceVersion != told.ResourceVersion {
				t.Errorf("a second pass with the same fault wrote the Backup again: %+v", again.Status.Conditions)
			}
			passes(t, src.reconciler(cached), src.ns, backup.Name, func(b *lodiav1alpha1.Backup) error {
				if ready := meta.FindStatusCondition(b.Status.Conditions, lodiav1alpha1.ConditionReady); strings.Contains(ready.Message, "failed and is tried again") {
					return errors.New(ready.Message)
				}
				return nil
			})
		})
	}
}

func removeSource(t *testing.T, ns string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := getControlPlane(t, ns, sourceName)
	if err := k8s.Delete(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(cached.Get(t.Context(), client.ObjectKeyFromObject(cp), &lodiav1alpha1.ControlPlane{}))
	})
	return cp
}

func replaceSource(t *testing.T, ns string) {
	t.Helper()
	old := removeSource(t, ns)
	create(t, controlPlane(ns, sourceName, ns))
	testenv.Eventually(t, func() error {
		seen := &lodiav1alpha1.ControlPlane{}
		if err := cached.Get(t.Context(), client.ObjectKeyFromObject(old), seen); err != nil || seen.UID == old.UID {
			return fmt.Errorf("the cache shows no ControlPlane %s after %s: %w", sourceName, old.UID, err)
		}
		return nil
	})
}

func deleteSource(t *testing.T, ns string) {
	t.Helper()
	cp := getControlPlane(t, ns, sourceName)
	const hold = "test.lodia.io/hold"
	holding := func(ctx context.Context, held bool) error {
		return retry.RetryOnConflict(retry.DefaultRetry, func() error {
			current := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), current); err != nil {
				return err
			}
			patch := client.MergeFromWithOptions(current.DeepCopy(), client.MergeFromWithOptimisticLock{})
			if held {
				controllerutil.AddFinalizer(current, hold)
			} else {
				controllerutil.RemoveFinalizer(current, hold)
			}
			return k8s.Patch(ctx, current, patch)
		})
	}
	if err := holding(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(holding(context.Background(), false)); err != nil {
			t.Error(err)
		}
	})
	if err := k8s.Delete(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		deleting := &lodiav1alpha1.ControlPlane{}
		if err := cached.Get(t.Context(), client.ObjectKeyFromObject(cp), deleting); err != nil || deleting.DeletionTimestamp.IsZero() {
			return fmt.Errorf("the cache shows the ControlPlane without its deletion: %w", err)
		}
		return nil
	})
}

func dropStore(t *testing.T, ns string) {
	t.Helper()
	editClass(t, ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup = lodiav1alpha1.EtcdBackup{} })
	grantClass(t, ns, sourceName, ns)
	cachedEtcd(t, ns, func(etcd *druidv1alpha1.Etcd) error {
		if etcd.Spec.Backup.Store != nil {
			return errors.New("the Etcd keeps its store")
		}
		return nil
	})
}

type withoutStatefulSets struct {
	client.Reader
}

func (w withoutStatefulSets) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, sts := obj.(*appsv1.StatefulSet); sts {
		return apierrors.NewNotFound(appsv1.Resource("statefulsets"), key.Name)
	}
	return w.Reader.Get(ctx, key, obj, opts...)
}

func TestARehearsalWaitsForWhatItsJobIsMadeFrom(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		blind func(r *datastore.BackupReconciler, src *source) *datastore.BackupReconciler
		words string
	}{
		{name: "no Etcd", blind: func(_ *datastore.BackupReconciler, src *source) *datastore.BackupReconciler {
			return src.reconciler(withoutEtcd{Client: cached})
		}, words: "a rehearsal of the restore waits for Etcd src-etcd, whose store the copy has to be in"},
		{name: "no Secret of the store", blind: func(r *datastore.BackupReconciler, _ *source) *datastore.BackupReconciler {
			r.Reader = hiding{r.Reader, lodiav1alpha1.EtcdBackupSecret.Name(sourceName)}
			return r
		}, words: "a rehearsal of the restore waits for Secret src-etcd-backup, whose keys name part of the store and read the copy"},
		{name: "no StatefulSet", blind: func(r *datastore.BackupReconciler, _ *source) *datastore.BackupReconciler {
			r.Reader = withoutStatefulSets{r.Reader}
			return r
		}, words: "a rehearsal of the restore waits for the StatefulSet of Etcd src-etcd"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			src := newSource(t, nil, nil)
			r := src.reconciler(cached)
			backup := src.copied(t, r, "b")
			passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
			job := getJob(t, src.ns, backup.UID)
			if err := k8s.Delete(t.Context(), job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error { return gone(cached.Get(t.Context(), client.ObjectKeyFromObject(job), &batchv1.Job{})) })

			blind := c.blind(r, src)
			passes(t, blind, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, c.words))
			if result, err := reconcileBackup(blind, src.ns, backup.Name); err != nil || result.RequeueAfter != 10*time.Second {
				t.Errorf("a pass that waits for what its Job is made from returned %+v, %v; want a requeue in 10s", result, err)
			}
		})
	}
}

func cachedAnswer(t *testing.T, job *batchv1.Job, want rehearsal.Answer) {
	t.Helper()
	testenv.Eventually(t, func() error {
		seen := &batchv1.Job{}
		if err := cached.Get(t.Context(), client.ObjectKeyFromObject(job), seen); err != nil || rehearsal.Of(seen).Answer != want {
			return fmt.Errorf("the cache shows the Job without its answer %s: %w", want, err)
		}
		return nil
	})
}

var provenElsewhere = map[string]string{
	rehearsal.AnswerAnnotation: string(rehearsal.Proven), rehearsal.AnsweredAnnotation: "2026-12-15T00:00:00Z", rehearsal.WordsAnnotation: "the mark came back",
}

func foreignJob(t *testing.T, backup *lodiav1alpha1.Backup, suspended bool, annotations map[string]string) *batchv1.Job {
	t.Helper()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: task(backup.UID), Namespace: backup.Namespace, Labels: rehearsal.Labels(sourceName), Annotations: annotations},
		Spec: batchv1.JobSpec{Suspend: new(suspended), Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "other", Image: "other"}},
		}}},
	}
	create(t, job)
	return job
}

func TestARehearsalLeavesAJobOfItsNameThatItDoesNotControl(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	t.Run("unanswered", func(t *testing.T) {
		r := src.reconciler(cached)
		backup := src.copied(t, r, "unanswered")
		foreignJob(t, backup, true, nil)

		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere,
			fmt.Sprintf("Job %s is not this Backup's (it has no controller): delete it if nobody needs it", task(backup.UID))))
		if result, err := reconcileBackup(r, src.ns, backup.Name); err != nil || result.RequeueAfter != time.Minute {
			t.Errorf("a pass beside a Job it does not control returned %+v, %v; want a requeue in a minute", result, err)
		}
		if job := getJob(t, src.ns, backup.UID); !ptr.Deref(job.Spec.Suspend, false) || len(job.Annotations) != 0 {
			t.Errorf("a Job the Backup does not control was resumed %t or answered %v", !ptr.Deref(job.Spec.Suspend, false), job.Annotations)
		}
	})
	t.Run("running, and answered proven", func(t *testing.T) {
		r := src.reconciler(cached)
		backup := src.copied(t, r, "running-proven")
		foreignJob(t, backup, false, provenElsewhere)

		passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere,
			fmt.Sprintf("Job %s is not this Backup's (it has no controller): delete it if nobody needs it", task(backup.UID))))
	})
	t.Run("left by the tidy of a Backup with rehearsals off", func(t *testing.T) {
		r := src.reconciler(cached)
		r.Places = &rehearsal.Places{Max: 0}
		backup := src.copied(t, r, "off-beside")
		job := foreignJob(t, backup, true, nil)
		cachedAnswer(t, job, "")

		passes(t, r, src.ns, backup.Name, func(b *lodiav1alpha1.Backup) error {
			if b.Annotations[lodiav1alpha1.SealedUIDAnnotation] != string(b.UID) {
				return fmt.Errorf("the Backup is not tidied yet: %v", b.Status.Conditions)
			}
			return nil
		})
		if again := getJob(t, src.ns, backup.UID); again == nil || again.UID != job.UID || !again.DeletionTimestamp.IsZero() {
			t.Errorf("the tidy of a Backup took Job %s, which it does not control", job.Name)
		}
	})
	t.Run("answered proven, and read from the cache alone", func(t *testing.T) {
		r := src.reconciler(cached)
		backup := src.copied(t, r, "proven-elsewhere")
		job := foreignJob(t, backup, true, provenElsewhere)
		cachedAnswer(t, job, rehearsal.Proven)
		r.Reader = unreadableJobs{r.Reader}

		testenv.Eventually(t, func() error {
			if _, err := reconcileBackup(r, src.ns, backup.Name); !errors.Is(err, errJobUnread) {
				return fmt.Errorf("a pass over a Job it does not control, read from the cache, returned %s, want the live read's error", fmt.Sprint(err))
			}
			return nil
		})
		if ready := meta.FindStatusCondition(getBackup(t, src.ns, backup.Name).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil && ready.Status == metav1.ConditionTrue {
			t.Errorf("a Job the Backup does not control made it Ready: %s", ready.Message)
		}
	})
}

func upgradeSource(t *testing.T, ns string) {
	t.Helper()
	src := getControlPlane(t, ns, sourceName)
	patch := client.MergeFrom(src.DeepCopy())
	src.Spec.Version = "v1.39.0"
	if err := k8s.Patch(t.Context(), src, patch); err != nil {
		t.Fatal(err)
	}
	applyTarget(t, src, "v1.39.0", revision, nil)
	testenv.Eventually(t, func() error {
		cp := &lodiav1alpha1.ControlPlane{}
		if err := cached.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: sourceName}, cp); err != nil {
			return err
		}
		if cp.Status.Target == nil || cp.Status.Target.Version != "v1.39.0" {
			return fmt.Errorf("the cache shows the target %+v", cp.Status.Target)
		}
		return nil
	})
}

func TestAPassLooksAtTheStepsFromTheLastBack(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	createBackup(t, src.ns, "b", nil)
	backup := passes(t, r, src.ns, "b", sealed)
	seal := src.sealKey(t, backup.UID).GetModRevision()
	finishFlush(t, src.ns, task(backup.UID), druidv1alpha1.TaskStateSucceeded, time.Now())
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, ""))
	for _, obj := range []client.Object{&druidv1alpha1.EtcdOpsTask{}} {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: src.ns, Name: task(backup.UID)}, obj); err != nil {
			t.Fatal(err)
		}
		if err := k8s.Delete(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error {
			return gone(cached.Get(t.Context(), client.ObjectKeyFromObject(obj), &druidv1alpha1.EtcdOpsTask{}))
		})
	}
	if _, err := reconcileBackup(src.reconciler(unreadCopies{cached}), src.ns, "b"); !errors.Is(err, errCopyUnread) || getFlush(t, src.ns, backup.UID) != nil {
		t.Fatalf("a pass that cannot read the copy task returned %v and asked for another snapshot %t; want its error and none", err, getFlush(t, src.ns, backup.UID) != nil)
	}
	finishCopy(t, src.ns, task(backup.UID), druidv1alpha1.EtcdCopyBackupsTaskSucceeded, "")
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
	copyTask := getCopyTask(t, src.ns, backup.UID)
	if err := k8s.Delete(t.Context(), copyTask); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(cached.Get(t.Context(), client.ObjectKeyFromObject(copyTask), &druidv1alpha1.EtcdCopyBackupsTask{}))
	})
	passes(t, r, src.ns, "b", readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
	if getFlush(t, src.ns, backup.UID) != nil || getCopyTask(t, src.ns, backup.UID) != nil || src.sealKey(t, backup.UID).GetModRevision() != seal {
		t.Fatal("a pass past the copy asked for a step before it again")
	}
}

type unreadCopies struct {
	client.Client
}

var errCopyUnread = errors.New("injected: the copy task cannot be read")

func (c unreadCopies) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*druidv1alpha1.EtcdCopyBackupsTask); ok {
		return errCopyUnread
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

type withoutEtcd struct {
	client.Client
}

func (c withoutEtcd) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, etcd := obj.(*druidv1alpha1.Etcd); etcd {
		return apierrors.NewNotFound(druidv1alpha1.Resource("etcds"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestACopyWhoseSourceHasNoEtcdWaitsForIt(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	r := src.reconciler(cached)
	backup := src.copied(t, r, "b")
	blind := src.reconciler(withoutEtcd{Client: cached})
	passes(t, blind, src.ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "ControlPlane src controls no Etcd src-etcd, whose store the copy has to be in"))
	passes(t, r, src.ns, backup.Name, readyIs(metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it"))
}
