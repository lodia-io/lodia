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

func TestAJobIsResumedOnlyWhileFewerThanTheMostRunUnanswered(t *testing.T) {
	for _, c := range []struct {
		name    string
		max     int
		others  []*batchv1.Job
		running int
		resumed bool
	}{
		{name: "a free place", max: 2, others: []*batchv1.Job{job("a", now)}, running: 1, resumed: true},
		{name: "every place taken", max: 2, others: []*batchv1.Job{job("a", now), job("b", now)}, running: 2},
		{name: "places held by Jobs suspended, answered or going", max: 1, others: []*batchv1.Job{suspended(job("a", now)), answered(job("b", now)), deleting(job("c", now))}, resumed: true},
		{name: "rehearsals off", max: 0},
		{name: "a running Job that rehearses nothing", max: 1, others: []*batchv1.Job{unlabelled(job("a", now))}, resumed: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			waiting := suspended(job("waiting", now))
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

			running, resumed, err := places.Resume(t.Context(), cl, cl, "lodia/backup", read)

			if err != nil || running != c.running || resumed != c.resumed {
				t.Errorf("Resume found %d running and resumed %t, %v; want %d and %t", running, resumed, err, c.running, c.resumed)
			}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(waiting), read); err != nil {
				t.Fatal(err)
			}
			if ptr.Deref(read.Spec.Suspend, false) == c.resumed {
				t.Errorf("the Job is suspended %t after Resume said %t", *read.Spec.Suspend, resumed)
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
			if _, _, err := places.Resume(t.Context(), cl, cl, "lodia/backup", read); err != nil {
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

	running, resumed, err := (&rehearsal.Places{Max: 1}).Resume(t.Context(), cache, api, "lodia/backup", read)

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

	_, resumed, err := (&rehearsal.Places{Max: 1}).Resume(t.Context(), cl, cl, "lodia/backup", stale)

	if !apierrors.IsConflict(err) || resumed {
		t.Errorf("a stale Job was resumed %t, %v; want a conflict and nothing resumed", resumed, err)
	}
}
