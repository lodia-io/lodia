// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal_test

import (
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/rehearsal"
)

func suspended(j *batchv1.Job) *batchv1.Job {
	j.Spec.Suspend = new(true)
	return j
}

func answered(j *batchv1.Job) *batchv1.Job {
	j.Annotations = map[string]string{contract.RehearsalAnswerAnnotation: string(rehearsal.Proven), contract.RehearsalAnsweredAnnotation: now.Format(time.RFC3339)}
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

	if err != nil || resumed {
		t.Errorf("a stale Job was resumed %t, %v; want neither", resumed, err)
	}
}
