// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"context"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// Resume resumes job once fewer than Max others run, and returns how many do: those resumed and not answered yet.
// A conflict resumes nothing, and the next pass tries again.
func (p *Places) Resume(ctx context.Context, c client.Client, live client.Reader, manager string, job *batchv1.Job) (int, bool, error) {
	if err := p.fence.Acquire(ctx); err != nil {
		return 0, false, err
	}
	defer p.fence.Release()
	reader := live
	if p.fence.Cached() {
		reader = c
	}
	jobs := &batchv1.JobList{}
	if err := reader.List(ctx, jobs, client.MatchingLabels{contract.RehearsalLabel: contract.RestoreRehearsal}); err != nil {
		return 0, false, err
	}
	running := 0
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if j.DeletionTimestamp.IsZero() && !ptr.Deref(j.Spec.Suspend, false) && Of(j).Answer == "" {
			running++
		}
	}
	if running >= p.Max {
		return running, false, nil
	}
	patch := client.MergeFromWithOptions(job.DeepCopy(), client.MergeFromWithOptimisticLock{})
	job.Spec.Suspend = new(false)
	err := p.fence.Wrote(ctx, c, job, c.Patch(ctx, job, patch, client.FieldOwner(manager)))
	if apierrors.IsConflict(err) {
		return running, false, nil
	}
	return running, err == nil, err
}
