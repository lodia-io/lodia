// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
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
	// Live: for a deleted Etcd that the cache still holds, the claims of the one that has its name now would be labelled and reclaimed.
	etcd, err := r.Druid.Get(ctx, r.Reader, cp)
	if err != nil {
		return &Built{Err: err}
	}
	// Nothing is applied any more, so no refusal hides what the deletion waits for.
	writes.Whole(lodiav1alpha1.ConditionDatastoreReady)
	out := &Built{generation: cp.Generation, known: true}
	switch {
	case etcd != nil && etcd.ControlledBy(cp):
		r.endEtcd(ctx, cp, etcd, memory, apiServersEnded, out)
	case etcd != nil:
		memory.log.Info(ctx, r.Clock.Now(), "leaving the Etcd, its store and the claims its StatefulSet uses alone", errors.New("the ControlPlane does not control it"), "etcd", contract.EtcdName(cp.Name))
		out.deletes(fmt.Sprintf("Etcd %s is not this ControlPlane's, so its store and the claims its StatefulSet uses are left alone", contract.EtcdName(cp.Name)))
		out.Released, out.Err = r.release(ctx, cp)
	default:
		out.deletes("the Etcd is gone, and its claims go as the class says")
		if out.Err = r.reclaimClaims(ctx, cp, memory); out.Err == nil {
			out.Released, out.Err = r.release(ctx, cp)
		}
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

// endEtcd deletes the Etcd once each of its claims has its label and the API servers have ended.
// They cannot without a member that is ready, so it waits for them only while there is one.
func (r *Part) endEtcd(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, memory *Memory, apiServersEnded bool, out *Built) {
	// A claim that has no label yet can only be this Etcd's: VolumesExist kept that from being created while anything else stood there.
	_, unlabelled := r.labelClaims(ctx, cp, etcd.Class())
	rollout, unread := r.Druid.Rollout(ctx, r.Client, r.Reader, &memory.engine, etcd)
	if out.datastore = cp.Status.Datastore; unread == nil {
		out.datastore = datastoreStatus(cp, etcd, rollout)
	}
	out.Err = errors.Join(unlabelled, unread)
	left := memory.deletedSince.Add(contract.PodsEndWithin).Sub(r.Clock.Now())
	waits := !etcd.Deleting() && !apiServersEnded && left > 0 && (unread != nil || etcd.ReadyMembers(rollout) > 0)
	if waits {
		out.deletes("the API servers end first, within two minutes, and the Etcd goes after them")
	} else {
		out.deletes("the Etcd goes, then its snapshots and its claims as the class says")
	}
	switch {
	case etcd.Deleting() || unlabelled != nil:
	case waits:
		out.Again = left
	default:
		err := client.IgnoreNotFound(r.Druid.Delete(ctx, r.Client, etcd))
		if err == nil {
			logf.FromContext(ctx).Info("deleting the Etcd", "etcd", etcd.Name())
		}
		out.Err = errors.Join(out.Err, writeOf("Etcd "+etcd.Name(), err))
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
