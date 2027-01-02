// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/objectwrite"
)

// Finalize takes the next step of the deletion of cp.
func (r *Part) Finalize(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory, apiServersEnded bool, refused []apistatus.Refusal) *Built {
	if !controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) {
		return &Built{}
	}
	if memory.deletedSince.IsZero() {
		memory.deletedSince = r.Clock.Now()
	}
	// Live: a cache that is behind shows none where one runs, whose claims would go under it.
	set, err := etcdOf(ctx, r.Reader, cp)
	if err != nil {
		return &Built{Err: err}
	}
	// Nothing is applied any more, so no refusal hides what the deletion waits for.
	writes.Whole(lodiav1alpha1.ConditionDatastoreReady)
	out, name := &Built{generation: cp.Generation, known: true}, contract.EtcdName(cp.Name)
	switch {
	case set == nil:
		r.endClaims(ctx, cp, memory, out)
	case metav1.IsControlledBy(set, cp):
		r.endEtcd(ctx, cp, set, memory, apiServersEnded, out)
	default:
		memory.log.Info(ctx, r.Clock.Now(), "leaving the StatefulSet, its store and the claims it uses alone", errors.New("the ControlPlane does not control it"), "statefulSet", name)
		out.deletes(fmt.Sprintf("StatefulSet %s is not this ControlPlane's, so its store and the claims it uses are left alone", name))
		out.Released, out.Err = r.release(ctx, cp)
	}
	out.tellRefused(append(refused, refusedIn(out.Err)...))
	return out
}

func (b *Built) deletes(message string) {
	b.found.Awaited = new(notReady(lodiav1alpha1.ReasonDeleting, "the ControlPlane is being deleted: "+message))
}

// tellRefused ends the message with the refusals, and has the pass come back, since no event tells of the end of one.
// In Found.Refused its reason would take the place of Deleting, by which Ready quotes the message.
func (b *Built) tellRefused(refused []apistatus.Refusal) {
	if len(refused) == 0 {
		return
	}
	b.Again = consistency.Soonest(b.Again, time.Minute)
	if b.found.Awaited != nil {
		b.found.Awaited.Message += "; " + strings.Join(apistatus.Refusals("the API server refuses Lodia's write of ", refused), "; ")
	}
}

// unwritten is a write that failed, with its object.
type unwritten struct {
	error
	object string
}

func (u unwritten) Unwrap() error { return u.error }

func writeOf(object string, err error) error {
	if err == nil {
		return nil
	}
	return unwritten{err, object}
}

func refusedIn(err error) []apistatus.Refusal {
	if joined, ok := errors.AsType[interface {
		error
		Unwrap() []error
	}](err); ok {
		var refused []apistatus.Refusal
		for _, each := range joined.Unwrap() {
			refused = append(refused, refusedIn(each)...)
		}
		return refused
	}
	if write, ok := errors.AsType[unwritten](err); ok && apistatus.Refused(write) {
		return []apistatus.Refusal{{Object: write.object, Why: apistatus.Why(write)}}
	}
	return nil
}

// endEtcd deletes the StatefulSet once the API servers have ended.
// They cannot without a member that is ready, so it waits for them only while there is one.
func (r *Part) endEtcd(ctx context.Context, cp *lodiav1alpha1.ControlPlane, set *appsv1.StatefulSet, memory *Memory, apiServersEnded bool, out *Built) {
	out.datastore = cp.Status.Datastore
	// A record that cannot be read holds up no deletion.
	if current, err := etcdSetOf(set); err == nil {
		out.datastore = datastoreStatus(cp, current)
	}
	deleting := !set.DeletionTimestamp.IsZero()
	left := memory.deletedSince.Add(contract.PodsEndWithin).Sub(r.Clock.Now())
	if !deleting && !apiServersEnded && left > 0 && set.Status.ReadyReplicas > 0 {
		out.deletes("the API servers end first, within two minutes, and the StatefulSet goes after them")
		out.Again = left
		return
	}
	out.deletes("the StatefulSet goes, then its snapshots and its claims as the class says")
	if deleting {
		return
	}
	if err := client.IgnoreNotFound(r.Delete(ctx, set, client.Preconditions{UID: &set.UID})); err != nil {
		out.Err = writeOf("StatefulSet "+set.Name, err)
		return
	}
	logf.FromContext(ctx).Info("deleting the StatefulSet", "statefulSet", set.Name)
}

// podsAgain is when a deletion looks at the pods again, which no watch brings.
const podsAgain = 5 * time.Second

// endClaims has the claims go once the StatefulSet and its pods are gone, and lets cp go after them.
func (r *Part) endClaims(ctx context.Context, cp *lodiav1alpha1.ControlPlane, memory *Memory, out *Built) {
	const gone = "the StatefulSet is gone, and its claims go as the class says"
	pods, err := etcdPods(ctx, r.Reader, cp)
	if err != nil {
		out.deletes(gone)
		out.Err = err
		return
	}
	if len(pods) > 0 {
		names := make([]string, 0, len(pods))
		for i := range pods {
			names = append(names, pods[i].Name)
		}
		slices.Sort(names)
		out.deletes(gone + " once its pods have ended: " + strings.Join(names, ", "))
		out.Again = podsAgain
		return
	}
	out.deletes(gone)
	if out.Err = r.reclaimClaims(ctx, cp, memory); out.Err == nil {
		out.Released, out.Err = r.release(ctx, cp)
	}
}

// release says whether the finalizer is off, or the ControlPlane gone.
func (r *Part) release(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (bool, error) {
	_, err := r.setFinalizer(ctx, cp, func(next *lodiav1alpha1.ControlPlane) {
		controllerutil.RemoveFinalizer(next, lodiav1alpha1.DatastoreFinalizer)
	})
	err = client.IgnoreNotFound(err)
	return err == nil, writeOf("ControlPlane "+cp.Name, err)
}
