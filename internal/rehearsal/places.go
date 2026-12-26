// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"context"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/fence"
)

// Places lets fleet.maxConcurrentRestoreRehearsals Jobs run at a time, over every reconciler that resumes one.
type Places struct {
	// Max is 0 where rehearsals are off.
	Max   int
	fence fence.Fence
}

// Resume resumes job where a place is free for it, and returns how many Jobs hold one and how many wait for one, job included.
// A ControlPlane's Job, which comes every day, leaves the last place to a Backup's, which a person waits for.
// A conflict resumes nothing, and comes back as the error, for the next pass to try again.
func (p *Places) Resume(ctx context.Context, c client.Client, live client.Reader, now time.Time, manager string, job *batchv1.Job) (running, waiting int, resumed bool, err error) {
	if err := p.fence.Acquire(ctx); err != nil {
		return 0, 0, false, err
	}
	defer p.fence.Release()
	reader := live
	if p.fence.Cached() {
		reader = c
	}
	jobs := &batchv1.JobList{}
	if err := reader.List(ctx, jobs, client.MatchingLabels{contract.RehearsalLabel: contract.RestoreRehearsal}); err != nil {
		return 0, 0, false, fmt.Errorf("list the Jobs that rehearse restores: %w", err)
	}
	backups := 0
	for i := range jobs.Items {
		j := &jobs.Items[i]
		switch {
		// The owner of a Job that Kubernetes ended may be paused or on its way out, and never judge it.
		case !j.DeletionTimestamp.IsZero() || Of(j).Answer != "" || finished(j):
		case !ptr.Deref(j.Spec.Suspend, false):
			running++
		default:
			waiting++
			if controlledBy(j, "Backup") {
				backups++
			}
		}
	}
	places := p.Max
	if controlledBy(job, "ControlPlane") {
		switch {
		case p.Max > 1:
			places--
		case backups > 0:
			places = 0
		}
	}
	if running >= places {
		return running, waiting, false, nil
	}
	patch := client.MergeFromWithOptions(job.DeepCopy(), client.MergeFromWithOptimisticLock{})
	job.Spec.Suspend = new(false)
	metav1.SetMetaDataAnnotation(&job.ObjectMeta, ResumedAnnotation, now.UTC().Format(time.RFC3339))
	if err := p.fence.Wrote(ctx, c, job, c.Patch(ctx, job, patch, client.FieldOwner(manager))); err != nil {
		return running, waiting, false, fmt.Errorf("resume Job %s: %w", job.Name, err)
	}
	return running, waiting, true, nil
}

func controlledBy(job *batchv1.Job, kind string) bool {
	controller := metav1.GetControllerOfNoCopy(job)
	return controller != nil && controller.Kind == kind
}
