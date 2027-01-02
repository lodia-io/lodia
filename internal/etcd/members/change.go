// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

const callTime = 7 * time.Second

// change makes the first step that nobody refuses, and says whether there was one.
// Where there was none it writes down what the members say.
func (r *Reconciler) change(ctx context.Context, read *reading, m memory, now time.Time) (bool, error) {
	waits := ""
	for _, s := range choose(read, m, now) {
		if s.do == wait {
			waits = cmp.Or(waits, s.waits)
			continue
		}
		refused, err := r.make(ctx, read, s, m, now)
		switch {
		case err != nil && (len(s.ask) > 0 || s.do == evictPod || s.deletes()):
			// Else a call that fails in each pass would never be told.
			return true, errors.Join(err, r.record(ctx, read, read.records, read.replicas(), cmp.Or(waits, s.waits), m, now))
		case err != nil || refused == nil:
			return true, err
		}
		logf.FromContext(ctx).V(1).Info("a change of the etcd cluster is refused", "pod", read.podName(s.of), "error", refused.Error())
		switch {
		case s.do == evictPod:
			r.keepRefusal(read, s.of, refused, now)
		case s.deletes():
			s.waits += ", and the API server refuses it: " + apistatus.Why(refused)
		}
		waits = cmp.Or(waits, s.waits)
	}
	return false, r.record(ctx, read, read.records, read.replicas(), waits, m, now)
}

// deletes says that the step asks the API server to delete an object.
func (s step) deletes() bool { return s.do == deleteClaim || s.do == deletePod || s.do == replacePod }

// make changes one thing at most.
// What it finds changed since the pass has read it, it leaves to the next pass.
func (r *Reconciler) make(ctx context.Context, read *reading, s step, m memory, now time.Time) (refused, err error) {
	log := logf.FromContext(ctx).WithValues("pod", read.podName(s.of))
	if s.deletes() || s.do == evictPod || s.do == promote || s.do == remove {
		if read, err = r.confirm(ctx, read, s, m, now); err != nil || read == nil {
			return nil, err
		}
	}
	of := &read.members[s.of]
	switch s.do {
	case wait:
	case writeRecords:
		if read.records.Seeding == nil && s.records.Seeding != nil {
			if begins, err := r.stillBegins(ctx, read); err != nil || !begins {
				return nil, err
			}
		}
		if start := s.records.Seeding; start != nil && start.Go != "" {
			if stays, err := r.claimStillStays(ctx, of.claim); err != nil || !stays {
				return nil, err
			}
		}
		log.Info("the record of the etcd cluster changes", "formed", s.records.Formed, "seeding", s.records.Seeding, "replicas", s.replicas)
		return nil, r.keep(ctx, read, s.records, s.replicas, m, now)
	case join:
		return r.join(ctx, read, s.joining, m, now)
	case writeWord:
		if s.word.Go {
			if stands, err := r.stillStarts(ctx, read); err != nil || !stands {
				return nil, err
			}
			if stays, err := r.claimStillStays(ctx, of.claim); err != nil || !stays {
				return nil, err
			}
		}
		log.Info("the etcd member gets a word", "word", s.word)
		text, err := etcdpage.WriteWord(s.word)
		if err != nil {
			return nil, fmt.Errorf("write the word for Pod %s: %w", of.pod.Name, err)
		}
		return nil, r.annotate(ctx, of.pod, lodiav1alpha1.EtcdStartAnnotation, string(text))
	case takeWordOff:
		log.Info("the word goes off the etcd member", "word", of.word.ID)
		return nil, r.annotate(ctx, of.pod, lodiav1alpha1.EtcdStartAnnotation, "")
	case markClaim:
		log.Info("the etcd member's claim is marked as one that has held data", "claim", of.claim.Name)
		return nil, r.annotate(ctx, of.claim, lodiav1alpha1.EtcdDataAnnotation, holdsData)
	case deleteClaim:
		log.Info("the etcd member's claim is deleted", "claim", of.claim.Name, "uid", of.claim.UID)
		return verdict(r.Delete(ctx, of.claim, client.Preconditions{UID: &of.claim.UID, ResourceVersion: &of.claim.ResourceVersion}))
	case deletePod:
		options := []client.DeleteOption{client.Preconditions{UID: &of.pod.UID}}
		// Nobody on such a Node tells that the pod has ended.
		// Its etcd may run on, and can elect nobody, since its member left the list first.
		force := read.cutOff(s.of, m, now)
		if force {
			options = append(options, client.GracePeriodSeconds(0))
		}
		log.Info("the etcd member's pod is deleted after its claim", "uid", of.pod.UID, "node", of.pod.Spec.NodeName, "force", force)
		return verdict(r.Delete(ctx, of.pod, options...))
	case evictPod:
		return r.evict(ctx, of.pod)
	case replacePod:
		log.Info("the etcd member's pod of an older template is deleted", "uid", of.pod.UID)
		return verdict(r.Delete(ctx, of.pod, client.Preconditions{UID: &of.pod.UID}))
	case addLearner:
		// By a copy that is behind, the member that another operator has added there could be gone again and its etcd still run.
		live := &appsv1.StatefulSet{}
		if stands, err := r.stands(ctx, read.set, live); err != nil || !stands || live.ResourceVersion != read.set.ResourceVersion {
			return nil, err
		}
		return r.tell(ctx, read, s, now)
	case promote, remove, moveLeader, disarm:
		return r.tell(ctx, read, s, now)
	}
	return nil, nil
}

// confirm is the reading as the API server and etcd have it now, and nil where its rows do not ask for the step any more.
// By the cache a pod may stay that is ending already, or a claim that is marked for deletion, whose data goes with the pod.
func (r *Reconciler) confirm(ctx context.Context, read *reading, s step, m memory, now time.Time) (*reading, error) {
	live, err := r.readLive(ctx, read)
	if err != nil || live == nil {
		return nil, err
	}
	r.survey(ctx, live, s.of)
	if s.do == deleteClaim {
		r.seek(ctx, live, m, now, true)
	}
	if s.do == remove {
		r.weigh(ctx, live, m, now)
	}
	if s.do == evictPod || s.do == replacePod {
		r.listAnew(ctx, live, s.of, m, now)
	}
	if !slices.ContainsFunc(choose(live, m, now), func(row step) bool { return row.do == s.do && row.of == s.of }) {
		return nil, nil
	}
	return live, nil
}

// readLive is the reading with the StatefulSet, the claims and the pods as the API server has them now.
// It is nil where one of them is gone or is another, or where the StatefulSet has changed.
func (r *Reconciler) readLive(ctx context.Context, read *reading) (*reading, error) {
	live := *read
	live.set = &appsv1.StatefulSet{}
	of := []struct{ cached, live client.Object }{{read.set, live.set}}
	for i, cached := range read.members {
		if cached.claim != nil {
			live.members[i].claim = &corev1.PersistentVolumeClaim{}
			of = append(of, struct{ cached, live client.Object }{cached.claim, live.members[i].claim})
		}
		if cached.pod != nil {
			live.members[i].pod = &corev1.Pod{}
			of = append(of, struct{ cached, live client.Object }{cached.pod, live.members[i].pod})
		}
	}
	for _, each := range of {
		if stands, err := r.stands(ctx, each.cached, each.live); err != nil || !stands {
			return nil, err
		}
	}
	if live.set.ResourceVersion != read.set.ResourceVersion {
		return nil, nil
	}
	return &live, nil
}

// listAnew asks a voter that stays for the members once more: another operator may have removed one, which no record names yet.
// One that does not answer now serves nobody for the rows.
func (r *Reconciler) listAnew(ctx context.Context, live *reading, without int, m memory, now time.Time) {
	if live.quorum == nil {
		return
	}
	for _, i := range live.voters(without, m, now) {
		live.members[i].answer, live.members[i].unasked = r.Etcd.Ask(ctx, live.cp.Name, live.set, live.members[i].pod)
		if listed := live.servedBy(i); listed != nil {
			live.quorum = listed
			return
		}
	}
}

// stillBegins asks the API server for each claim, since a start stays on record, and the cache may lack a claim or its mark.
func (r *Reconciler) stillBegins(ctx context.Context, read *reading) (bool, error) {
	live := *read
	for i := range live.members {
		claim := &corev1.PersistentVolumeClaim{}
		if err := client.IgnoreNotFound(r.Reader.Get(ctx, client.ObjectKey{Namespace: read.cp.Namespace, Name: read.claimName(i)}, claim)); err != nil {
			return false, err
		}
		live.members[i].claim = claim
	}
	return live.begins(), nil
}

// stillStarts asks the API server, since by an older copy of the start the pod would begin the cluster of a word that is no longer the newest.
func (r *Reconciler) stillStarts(ctx context.Context, read *reading) (bool, error) {
	live := &appsv1.StatefulSet{}
	if stands, err := r.stands(ctx, read.set, live); err != nil || !stands {
		return false, err
	}
	return live.Annotations[lodiav1alpha1.EtcdSeedingAnnotation] == read.set.Annotations[lodiav1alpha1.EtcdSeedingAnnotation], nil
}

// claimStillStays asks the API server, since the cache may not show yet that the claim is marked for deletion.
func (r *Reconciler) claimStillStays(ctx context.Context, claim *corev1.PersistentVolumeClaim) (bool, error) {
	live := &corev1.PersistentVolumeClaim{}
	stands, err := r.stands(ctx, claim, live)
	return stands && live.DeletionTimestamp.IsZero(), err
}

// stands reads live the object that the cache has, and says whether it is the same one.
func (r *Reconciler) stands(ctx context.Context, cached, live client.Object) (bool, error) {
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(cached), live); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return live.GetUID() == cached.GetUID(), nil
}

// join puts the members on record up to the first whose ordinal has no pod yet and a claim already: that one is a removed member's.
func (r *Reconciler) join(ctx context.Context, read *reading, joining []int, m memory, now time.Time) (refused, err error) {
	fits := 0
	for _, i := range joining {
		if i >= read.replicas() {
			claim := &corev1.PersistentVolumeClaim{}
			err := r.Reader.Get(ctx, client.ObjectKey{Namespace: read.cp.Namespace, Name: read.claimName(i)}, claim)
			if err == nil {
				refused = fmt.Errorf("PersistentVolumeClaim %s is still there", claim.Name)
				break
			}
			if !apierrors.IsNotFound(err) {
				return nil, err
			}
		}
		fits++
	}
	if fits == 0 {
		return refused, nil
	}
	records, replicas := read.recordsWith(joining[:fits])
	logf.FromContext(ctx).Info("etcd members are to join", "joins", records.Formed.Joins, "replicas", replicas)
	return nil, r.keep(ctx, read, records, replicas, m, now)
}

// keep writes the records with what is waited for beside them.
func (r *Reconciler) keep(ctx context.Context, read *reading, records etcd.Records, replicas int, m memory, now time.Time) error {
	next, waits := *read, ""
	next.records, next.set = records, read.set.DeepCopy()
	next.set.Spec.Replicas = new(int32(replicas))
	for _, s := range choose(&next, m, now) {
		waits = cmp.Or(waits, s.waits)
	}
	return r.record(ctx, read, records, replicas, waits, m, now)
}

// record writes the records, the replicas and what the members say in one patch, which names the version that was read.
func (r *Reconciler) record(ctx context.Context, read *reading, records etcd.Records, replicas int, waits string, m memory, now time.Time) error {
	records.Says = say(read, m, now, records, waits)
	written := read.set.DeepCopy()
	if err := records.Write(written); err != nil {
		return err
	}
	if replicas != read.replicas() {
		written.Spec.Replicas = new(int32(replicas))
	}
	if maps.Equal(read.set.Annotations, written.Annotations) && ptr.Equal(read.set.Spec.Replicas, written.Spec.Replicas) {
		return nil
	}
	return gone(r.Patch(ctx, written, client.MergeFromWithOptions(read.set, client.MergeFromWithOptimisticLock{}), client.FieldOwner(FieldManager)))
}

// annotate names the object's UID and version in its patch, and takes the key off where the value is empty.
// The patch names that key alone: the cache may leave out an object's other annotations, and a difference from its copy would take them off.
func (r *Reconciler) annotate(ctx context.Context, obj client.Object, key, value string) error {
	annotations := map[string]*string{key: nil}
	if value != "" {
		annotations[key] = &value
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": obj.GetUID(), "resourceVersion": obj.GetResourceVersion(), "annotations": annotations,
	}})
	if err != nil {
		return fmt.Errorf("write the annotation %s of %s: %w", key, obj.GetName(), err)
	}
	answered := obj.DeepCopyObject().(client.Object)
	return gone(r.Patch(ctx, answered, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)))
}

// evict is one request: the client would repeat one that a budget's stale status refuses ten times, each 10 s apart
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/registry/core/pod/storage/eviction.go,
// k8s.io/client-go@v0.37.4 rest/with_retry.go).
func (r *Reconciler) evict(ctx context.Context, pod *corev1.Pod) (refused, err error) {
	call, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	logf.FromContext(ctx).Info("the etcd member's pod of an older template is evicted", "pod", pod.Name, "uid", pod.UID)
	err = r.SubResource("eviction").Create(call, pod, &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: metav1.NewUIDPreconditions(string(pod.UID))},
	})
	if apierrors.IsTooManyRequests(err) || twoBudgets(err) || err != nil && call.Err() != nil && ctx.Err() == nil {
		return err, nil
	}
	return verdict(err)
}

// verdict tells a request that somebody has to let the API server take from one that failed.
func verdict(err error) (refused, failed error) {
	if apistatus.Refused(err) {
		return err, nil
	}
	return nil, gone(err)
}

// twoBudgets is of an answer without a reason, which the API server gives for a pod under more than one budget
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/registry/core/pod/storage/eviction.go#L230-L237).
func twoBudgets(err error) bool {
	_, answered := errors.AsType[*apierrors.StatusError](err)
	return answered && apierrors.ReasonForError(err) == metav1.StatusReasonUnknown
}

// keepRefusal has the budget's own account where the API server gives one.
func (r *Reconciler) keepRefusal(read *reading, i int, refused error, now time.Time) {
	why := apistatus.Why(refused)
	if cause, ok := apierrors.StatusCause(refused, policyv1.DisruptionBudgetCause); ok {
		why = apistatus.Line(cause.Message)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.remembered[client.ObjectKeyFromObject(read.cp)]
	of := &m.members[i]
	if of.denied.IsZero() {
		of.denied = now
	}
	of.denial = why
	r.remembered[client.ObjectKeyFromObject(read.cp)] = m
}

// gone takes an object that is not there any more, or has changed since, for what the next pass finds.
func gone(err error) error {
	return consistency.Locked(client.IgnoreNotFound(err))
}
