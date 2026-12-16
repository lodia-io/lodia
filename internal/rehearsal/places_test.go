// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"go.lodia.io/lodia/internal/rehearsal"
)

func suspended(j *batchv1.Job) *batchv1.Job {
	j.Spec.Suspend = new(true)
	return j
}

func answered(j *batchv1.Job) *batchv1.Job {
	j.Annotations = map[string]string{rehearsal.AnswerAnnotation: string(rehearsal.Proven), rehearsal.AnsweredAnnotation: now.Format(time.RFC3339)}
	return j
}

func unlabelled(j *batchv1.Job) *batchv1.Job {
	j.Labels = nil
	return j
}

func deleting(j *batchv1.Job) *batchv1.Job {
	j.DeletionTimestamp, j.Finalizers = new(metav1.Now()), []string{"test"}
	return j
}

func of(kind string, j *batchv1.Job) *batchv1.Job {
	j.OwnerReferences = []metav1.OwnerReference{{APIVersion: "lodia.io/v1alpha1", Kind: kind, Name: "owner", UID: "owner-uid", Controller: new(true)}}
	return j
}

func TestAJobIsResumedWhereAPlaceIsFreeForIt(t *testing.T) {
	over := job("over", now, ended(batchv1.JobFailed, "BackoffLimitExceeded", ""))
	for _, c := range []struct {
		name    string
		kind    string
		max     int
		others  []*batchv1.Job
		running int
		waiting int
		resumed bool
	}{
		{name: "a free place", kind: "Backup", max: 2, others: []*batchv1.Job{job("a", now)}, running: 1, waiting: 1, resumed: true},
		{name: "every place taken", kind: "Backup", max: 2, others: []*batchv1.Job{job("a", now), job("b", now)}, running: 2, waiting: 1},
		{name: "Jobs suspended, answered, over or going", kind: "Backup", max: 1, others: []*batchv1.Job{suspended(job("a", now)), answered(job("b", now)), deleting(job("c", now)), over}, waiting: 2, resumed: true},
		{name: "rehearsals off", kind: "Backup", max: 0, waiting: 1},
		{name: "a running Job that rehearses nothing", kind: "Backup", max: 1, others: []*batchv1.Job{unlabelled(job("a", now))}, waiting: 1, resumed: true},
		{name: "a ControlPlane's, and the last place", kind: "ControlPlane", max: 2, others: []*batchv1.Job{job("a", now)}, running: 1, waiting: 1},
		{name: "a ControlPlane's, and the last place but one", kind: "ControlPlane", max: 2, waiting: 1, resumed: true},
		{name: "a ControlPlane's, and the one place", kind: "ControlPlane", max: 1, others: []*batchv1.Job{suspended(of("ControlPlane", job("a", now))), suspended(of("Backup", answered(job("b", now))))}, waiting: 2, resumed: true},
		{name: "a ControlPlane's, and the one place taken", kind: "ControlPlane", max: 1, others: []*batchv1.Job{job("a", now)}, running: 1, waiting: 1},
		{name: "a ControlPlane's, and the one place that a Backup's waits for", kind: "ControlPlane", max: 1, others: []*batchv1.Job{suspended(of("Backup", job("a", now)))}, waiting: 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			waiting := suspended(of(c.kind, job("waiting", now)))
			objects := []client.Object{waiting}
			for _, j := range c.others {
				objects = append(objects, j)
			}
			cl := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(objects...).Build()
			read := &batchv1.Job{}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(waiting), read); err != nil {
				t.Fatal(err)
			}
			places := &rehearsal.Places{Max: c.max}

			running, waits, resumed, err := places.Resume(t.Context(), cl, cl, now, "lodia/backup", read)

			if err != nil || running != c.running || waits != c.waiting || resumed != c.resumed {
				t.Errorf("Resume found %d running, %d waiting and resumed %t, %v; want %d, %d and %t", running, waits, resumed, err, c.running, c.waiting, c.resumed)
			}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(waiting), read); err != nil {
				t.Fatal(err)
			}
			if ptr.Deref(read.Spec.Suspend, false) == c.resumed {
				t.Errorf("the Job is suspended %t after Resume said %t", *read.Spec.Suspend, resumed)
			}
			if at := read.Annotations[rehearsal.ResumedAnnotation]; c.resumed != (at == now.Format(time.RFC3339)) {
				t.Errorf("the Job says that it was resumed at %q after Resume said %t at %s", at, resumed, now)
			}
		})
	}
}

type slowLists struct{ client.Client }

func (s slowLists) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	time.Sleep(100 * time.Millisecond)
	return s.Client.List(ctx, list, opts...)
}

func TestTwoResumesAtOnceUnderALimitOfOneResumeOne(t *testing.T) {
	cl := slowLists{fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(suspended(job("a", now)), suspended(job("b", now))).Build()}
	places := &rehearsal.Places{Max: 1}
	var wg sync.WaitGroup
	for _, name := range []string{"a", "b"} {
		wg.Go(func() {
			read := &batchv1.Job{}
			if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "team-a", Name: name}, read); err != nil {
				t.Error(err)
				return
			}
			if _, _, _, err := places.Resume(t.Context(), cl, cl, now, "lodia/backup", read); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	jobs := &batchv1.JobList{}
	if err := cl.List(t.Context(), jobs); err != nil {
		t.Fatal(err)
	}
	if running := slices.DeleteFunc(jobs.Items, func(j batchv1.Job) bool { return ptr.Deref(j.Spec.Suspend, false) }); len(running) != 1 {
		t.Errorf("two resumes at once under a limit of 1 resumed %d Jobs", len(running))
	}
}

func TestTheFirstResumeFindsTheJobTheCacheMissed(t *testing.T) {
	cache := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(suspended(job("waiting", now))).Build()
	api := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(suspended(job("waiting", now)), job("running", now)).Build()
	read := &batchv1.Job{}
	if err := cache.Get(t.Context(), client.ObjectKey{Namespace: "team-a", Name: "waiting"}, read); err != nil {
		t.Fatal(err)
	}

	running, _, resumed, err := (&rehearsal.Places{Max: 1}).Resume(t.Context(), cache, api, now, "lodia/backup", read)

	if err != nil || running != 1 || resumed {
		t.Errorf("a resume beside a Job the cache lacks found %d running and resumed %t, %v; want 1 and nothing resumed", running, resumed, err)
	}
}

func TestAResumeFromAStaleJobResumesNothing(t *testing.T) {
	waiting := suspended(job("waiting", now))
	cl := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(waiting).Build()
	stale := &batchv1.Job{}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(waiting), stale); err != nil {
		t.Fatal(err)
	}
	fresh := stale.DeepCopy()
	fresh.Labels["touched"] = "true"
	if err := cl.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}

	_, _, resumed, err := (&rehearsal.Places{Max: 1}).Resume(t.Context(), cl, cl, now, "lodia/backup", stale)

	if !apierrors.IsConflict(err) || resumed {
		t.Errorf("a stale Job was resumed %t, %v; want a conflict and nothing resumed", resumed, err)
	}
}
