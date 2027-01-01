// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdtest

import (
	"cmp"
	"context"
	"fmt"
	"hash/fnv"
	"net"
	"reflect"
	"slices"
	"strconv"
	"sync"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/members"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/versions"
)

// word is the ID of the one that every tenant of Serve began by.
const word = "stand-in"

// Apply writes the StatefulSet that the builder renders from in, over the stored one and beside the claims that are left, and returns it as stored.
// What in leaves out is as many members as the ControlPlane asks for, the first certificates, a revision and two images.
func Apply(ctx context.Context, c client.Client, in etcd.Inputs) (*appsv1.StatefulSet, error) {
	cp := in.ControlPlane
	key := client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}
	stored := &appsv1.StatefulSet{}
	switch err := c.Get(ctx, key, stored); {
	case err == nil:
		in.Stored = stored
	case !apierrors.IsNotFound(err):
		return nil, err
	}
	claims := &corev1.PersistentVolumeClaimList{}
	if err := c.List(ctx, claims, client.InNamespace(cp.Namespace)); err != nil {
		return nil, err
	}
	in.Claims = slices.DeleteFunc(claims.Items, func(claim corev1.PersistentVolumeClaim) bool {
		_, ofEtcd := contract.EtcdClaimOrdinal(cp.Name, claim.Name)
		return !ofEtcd
	})
	if in.Members == 0 {
		in.Members = 1
		if cp.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
			in.Members = 3
		}
	}
	in.Generation, in.Revision = cmp.Or(in.Generation, 1), cmp.Or(in.Revision, "test")
	in.HelperImage, in.EtcdImage = cmp.Or(in.HelperImage, "registry.example/lodia-etcd:test"), cmp.Or(in.EtcdImage, versions.EngineEtcdImage)
	render, err := etcd.StatefulSet(in)
	if err != nil {
		return nil, err
	}
	pass := objectwrite.Writer{Client: c, Live: c, Manager: contract.BuilderFieldManager, Memory: &objectwrite.Memory{}}.Pass(cp, false)
	if err := pass.Apply(ctx, objectwrite.Object{Render: render})[0].Err(); err != nil {
		return nil, err
	}
	applied := &appsv1.StatefulSet{}
	return applied, c.Get(ctx, key, applied)
}

// SetupWithManager has mgr serve every StatefulSet of etcd through c, as it appears and whenever its spec or its wanted members change.
// It leaves one that a test has served since as that test wants it.
func SetupWithManager(mgr ctrl.Manager, c client.Client) error {
	return ctrl.NewControllerManagedBy(mgr).Named("etcd-stand-in").For(&appsv1.StatefulSet{}).Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		cp, ok := contract.ControlPlaneOfEtcd(req.Name)
		if !ok {
			return reconcile.Result{}, nil
		}
		serving.Lock()
		defer serving.Unlock()
		set := &appsv1.StatefulSet{}
		if err := c.Get(ctx, req.NamespacedName, set); err != nil {
			if apierrors.IsNotFound(err) {
				err = collect(ctx, c, req.Namespace, cp)
			}
			return reconcile.Result{}, err
		}
		if controlPlaneOf(set, cp) == nil {
			return reconcile.Result{}, nil
		}
		wanted, err := etcd.WantedMembers(set)
		if err != nil || set.Status.ObservedGeneration == set.Generation && ptr.Deref(set.Spec.Replicas, 1) == wanted {
			return reconcile.Result{}, err
		}
		return reconcile.Result{}, serve(ctx, c, req.Namespace, cp)
	}))
}

// serving lets a test that has served an etcd find no pass of a manager on its way over that.
var serving sync.Mutex

// Serve writes, for the StatefulSet of cp's etcd, what its members leave at rest: each runs the newest template and serves the cluster on record.
// It makes the pods with their claims, and replaces the pods of an older template.
// An option has it otherwise, and a later call without that option takes it back.
func Serve(ctx context.Context, c client.Client, namespace, cp string, options ...Option) error {
	serving.Lock()
	defer serving.Unlock()
	return serve(ctx, c, namespace, cp, options...)
}

// Collect ends the pods of cp's etcd whose StatefulSet is gone, and leaves their claims.
func Collect(ctx context.Context, c client.Client, namespace, cp string) error {
	serving.Lock()
	defer serving.Unlock()
	return collect(ctx, c, namespace, cp)
}

func collect(ctx context.Context, c client.Client, namespace, cp string) error {
	set := &appsv1.StatefulSet{}
	if err := client.IgnoreNotFound(c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: contract.EtcdName(cp)}, set)); err != nil {
		return err
	}
	return end(ctx, c, namespace, cp, func(pod *corev1.Pod) bool { return !metav1.IsControlledBy(pod, set) })
}

// Option is how an etcd or one of its members differs from one at rest.
type Option func(*situation)

// Down is a member whose pod runs, and whose etcd does not answer.
func Down(ordinal int) Option {
	return func(s *situation) { s.of(ordinal).down = true }
}

// Unscheduled is a member whose pod no node takes, for what the scheduler says.
func Unscheduled(ordinal int, message string) Option {
	return func(s *situation) { s.of(ordinal).unscheduled = message }
}

// Waiting is a member whose container of etcd does not start, for what the kubelet says, such as ImagePullBackOff.
func Waiting(ordinal int, reason, message string) Option {
	return func(s *situation) {
		s.of(ordinal).waiting = &corev1.ContainerStateWaiting{Reason: reason, Message: message}
	}
}

// Ended is a member whose container of etcd ended so before the one that runs or, beside Waiting, before the next.
func Ended(ordinal int, end corev1.ContainerStateTerminated) Option {
	end.StartedAt, end.FinishedAt = end.StartedAt.Rfc3339Copy(), end.FinishedAt.Rfc3339Copy()
	return func(s *situation) { s.of(ordinal).ended = &end }
}

// Says is the line on a member in etcd-says, which the members' controller words and the stand-in cannot.
func Says(ordinal int, line string) Option {
	return func(s *situation) { s.of(ordinal).says = line }
}

// Waits is the line in etcd-says on what the members' controller waits for, which the stand-in cannot word either.
func Waits(line string) Option {
	return func(s *situation) { s.waits = line }
}

// QuorumLost has each member of the cluster on record answer, and none of them read through the quorum.
func QuorumLost() Option {
	return func(s *situation) { s.quorumLost = true }
}

// Full has the members serve under etcd's alarm for space.
func Full() Option {
	return func(s *situation) { s.full = true }
}

// Rolling leaves the pods of these ordinals on the template before the newest, and every other member runs the newest.
func Rolling(ordinals ...int) Option {
	return func(s *situation) {
		for _, ordinal := range ordinals {
			s.of(ordinal).older = true
		}
	}
}

// Unobserved has the StatefulSet controller not know the newest generation yet, so that it touches no pod either.
// A manager of SetupWithManager serves such a StatefulSet at once.
func Unobserved() Option {
	return func(s *situation) { s.unobserved = true }
}

type situation struct {
	members                      map[int]*member
	quorumLost, full, unobserved bool
	waits                        string
}

type member struct {
	down, older       bool
	unscheduled, says string
	waiting           *corev1.ContainerStateWaiting
	ended             *corev1.ContainerStateTerminated
}

func (s *situation) of(ordinal int) *member {
	if s.members[ordinal] == nil {
		s.members[ordinal] = &member{}
	}
	return s.members[ordinal]
}

func (s *situation) serves(ordinal int) bool { return s.of(ordinal).answers() && !s.quorumLost }

func (m *member) runs() bool { return m.unscheduled == "" && m.waiting == nil }

func (m *member) answers() bool { return m.runs() && !m.down }

func serve(ctx context.Context, c client.Client, namespace, cp string, options ...Option) error {
	s := &situation{members: map[int]*member{}}
	for _, option := range options {
		option(s)
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error { return s.write(ctx, c, namespace, cp) })
}

func (s *situation) write(ctx context.Context, c client.Client, namespace, cp string) error {
	set := &appsv1.StatefulSet{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: contract.EtcdName(cp)}, set); err != nil || !set.DeletionTimestamp.IsZero() {
		return err
	}
	owner := controlPlaneOf(set, cp)
	if owner == nil {
		return fmt.Errorf("StatefulSet %s is not ControlPlane %s's", set.Name, cp)
	}
	wanted, err := etcd.WantedMembers(set)
	if err != nil {
		return err
	}
	records, err := etcd.RecordsOf(set)
	if err != nil {
		return err
	}
	if err := s.possible(set, records, int(wanted)); err != nil {
		return err
	}
	scaled := set.DeepCopy()
	scaled.Spec.Replicas = &wanted
	if err := record(ctx, c, scaled, set); err != nil {
		return err
	}
	set = scaled
	pods, err := s.pods(ctx, c, set, cp)
	if err != nil {
		return err
	}
	before := set.DeepCopy()
	if s.unobserved {
		set.Status.ObservedGeneration = min(set.Status.ObservedGeneration, set.Generation-1)
	} else {
		revision, err := revisionOf(set)
		if err != nil {
			return err
		}
		set.Status = counted(set, revision, slices.DeleteFunc(slices.Clone(pods), func(pod *corev1.Pod) bool { return pod == nil }))
	}
	if err := report(ctx, c, set, before); err != nil {
		return err
	}
	if records, err = s.records(records, set, owner, pods); err != nil {
		return err
	}
	written := set.DeepCopy()
	if err := records.Write(written); err != nil {
		return err
	}
	return record(ctx, c, written, set)
}

// controlPlaneOf is nil for a StatefulSet of another.
func controlPlaneOf(set *appsv1.StatefulSet, cp string) *metav1.OwnerReference {
	owner := metav1.GetControllerOf(set)
	if owner == nil || owner.Kind != "ControlPlane" || owner.Name != cp {
		return nil
	}
	return owner
}

// possible refuses what no cluster could show, or what would read as something else than it is named.
func (s *situation) possible(set *appsv1.StatefulSet, records etcd.Records, wanted int) error {
	answer := wanted
	for ordinal, m := range s.members {
		if ordinal >= wanted {
			return fmt.Errorf("StatefulSet %s has no member %d: %d are wanted", set.Name, ordinal, wanted)
		}
		if !m.answers() {
			answer--
		}
	}
	switch {
	case s.quorumLost && records.Formed == nil:
		return fmt.Errorf("StatefulSet %s has no etcd cluster on record that could lose its quorum: serve it first", set.Name)
	case s.full && answer == 0:
		return fmt.Errorf("no member of StatefulSet %s answers and could name an alarm", set.Name)
	case s.unobserved && set.Generation == 1 && set.Status.ObservedGeneration == 1:
		return fmt.Errorf("StatefulSet %s has had one generation, and the status before it counts nothing: change its spec first", set.Name)
	}
	return nil
}

// record writes as the members' controller does, and sends nothing where nothing changes.
func record(ctx context.Context, c client.Client, written, read *appsv1.StatefulSet) error {
	if reflect.DeepEqual(written, read) {
		return nil
	}
	return c.Patch(ctx, written, client.MergeFromWithOptions(read, client.MergeFromWithOptimisticLock{}), client.FieldOwner(members.FieldManager))
}

// pods are by ordinal, and nil for a member without one.
func (s *situation) pods(ctx context.Context, c client.Client, set *appsv1.StatefulSet, cp string) ([]*corev1.Pod, error) {
	revision, err := revisionOf(set)
	if err != nil {
		return nil, err
	}
	pods := make([]*corev1.Pod, *set.Spec.Replicas)
	if err := end(ctx, c, set.Namespace, cp, func(pod *corev1.Pod) bool {
		ordinal, err := strconv.Atoi(pod.Labels[appsv1.PodIndexLabel])
		return !metav1.IsControlledBy(pod, set) || err == nil && ordinal >= len(pods) && !s.unobserved
	}); err != nil {
		return nil, err
	}
	for i := range pods {
		pod, err := s.pod(ctx, c, set, revision, i)
		if err != nil {
			return nil, err
		}
		if pod == nil {
			continue
		}
		before := pod.DeepCopy()
		s.of(i).tell(pod, s.serves(i))
		if err := report(ctx, c, pod, before); err != nil {
			return nil, err
		}
		pods[i] = pod
	}
	return pods, nil
}

// pod is the one that stands or, where that could not come to say what the member says, one in its place.
func (s *situation) pod(ctx context.Context, c client.Client, set *appsv1.StatefulSet, revision string, ordinal int) (*corev1.Pod, error) {
	m, on := s.of(ordinal), node
	if m.unscheduled != "" {
		on = ""
	}
	pod := &corev1.Pod{}
	err := c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: set.Name + "-" + strconv.Itoa(ordinal)}, pod)
	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	stands := err == nil
	hasRun := slices.ContainsFunc(pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool {
		return c.State.Running != nil || c.LastTerminationState.Terminated != nil
	})
	fits := stands && pod.DeletionTimestamp.IsZero() && pod.Spec.NodeName == on && (m.waiting == nil || m.ended != nil || !hasRun)
	switch newest := pod.Labels[appsv1.ControllerRevisionHashLabelKey] == revision; {
	case s.unobserved && !stands:
		return nil, nil
	case fits && (s.unobserved || newest != m.older):
		return pod, nil
	case s.unobserved, m.older:
		return nil, fmt.Errorf("no Pod %s-%d stands so, and the StatefulSet controller makes none of an older template: serve it so before the template changes", set.Name, ordinal)
	case stands:
		if err := client.IgnoreNotFound(c.Delete(ctx, pod, client.GracePeriodSeconds(0))); err != nil {
			return nil, err
		}
	}
	return standing(ctx, c, set, revision, ordinal, on)
}

func (m *member) tell(pod *corev1.Pod, serves bool) {
	if m.unscheduled != "" {
		pod.Status.Phase = corev1.PodPending
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: m.unscheduled}}
		return
	}
	// What a container says of its last end stays as long as its pod.
	var container corev1.ContainerStatus
	if len(pod.Status.ContainerStatuses) > 0 {
		container = pod.Status.ContainerStatuses[0]
	}
	spec := etcdOf(pod)
	container.Name, container.Image, container.Ready, container.Started = spec.Name, spec.Image, serves, new(m.runs())
	if m.ended != nil && !equality.Semantic.DeepEqual(container.LastTerminationState.Terminated, m.ended) {
		container.LastTerminationState.Terminated, container.State = m.ended, corev1.ContainerState{}
		container.RestartCount++
	}
	if m.waiting != nil {
		container.State = corev1.ContainerState{Waiting: m.waiting}
	} else if container.State.Running == nil {
		container.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now().Rfc3339Copy()}}
	}
	saysOf(pod, addressOf(pod), container)
}

// addressOf tells the pods of two tenants apart.
func addressOf(pod *corev1.Pod) string {
	sum := fnv.New32a()
	_, _ = sum.Write([]byte(pod.Namespace + "/" + pod.Name))
	parts := sum.Sum(nil)
	return net.IPv4(10, parts[1], parts[2], parts[3]).String()
}

// records are those on record with what these pods say.
// A cluster goes on record with the first member that serves, and each that serves votes from then on.
func (s *situation) records(r etcd.Records, set *appsv1.StatefulSet, owner *metav1.OwnerReference, pods []*corev1.Pod) (etcd.Records, error) {
	birth, err := etcd.BirthOf(set)
	if err != nil {
		return r, err
	}
	cp, first := owner.Name, contract.EtcdPodName(owner.Name, 0)
	idOf := func(word, pod string) etcdpage.ID {
		return etcdpage.Word{ID: word}.Cluster(string(owner.UID), etcd.PeerURL(set.Namespace, cp, pod))
	}
	cluster, from, known := idOf(word, first), etcd.FromFound, []etcd.Voter(nil)
	if r.Formed != nil {
		cluster, known = r.Formed.Cluster, r.Formed.Voters
	}
	says := &etcd.Says{Waits: s.waits}
	if r.Says != nil {
		says.Started = r.Says.Started
	}
	var voters []etcd.Voter
	for i, pod := range pods {
		m, said := s.of(i), etcd.MemberSays{Name: contract.EtcdPodName(cp, i), Says: s.of(i).says}
		voter := etcd.Voter{Name: said.Name, ID: idOf("member", said.Name)}
		on := slices.IndexFunc(known, func(v etcd.Voter) bool { return v.Name == said.Name })
		if on >= 0 {
			voter = known[on]
		}
		if pod != nil {
			said.Pod, said.Revision = pod.UID, pod.Labels[appsv1.ControllerRevisionHashLabelKey]
			if m.runs() {
				said.State = etcdpage.StateRuns
			}
			if m.answers() {
				said.ID, said.Serves = &voter.ID, s.serves(i)
				said.Votes = said.Serves || on >= 0
				if s.full {
					says.Alarms = []string{etcdserverpb.AlarmType_NOSPACE.String()}
				}
			}
		}
		if said.Serves {
			says.Cluster = &cluster
		}
		if said.Serves || on >= 0 {
			voters = append(voters, voter)
		}
		says.Members = append(says.Members, said)
	}
	r.Says = says
	if says.Cluster == nil {
		return r, nil
	}
	if r.Formed == nil {
		if birth != nil {
			from = birth.From
			says.Started = &etcd.Started{Cluster: cluster, From: from, Member: first, Word: word}
		}
		minor, _ := versions.Minor(versions.EngineEtcdVersion)
		r.Formed, r.Seeding = &etcd.Formed{Cluster: cluster, From: from, Minor: minor}, nil
		r.Born = cmp.Or(r.Born, &cluster)
	}
	r.Formed.Voters = voters
	return r, nil
}

// end deletes at once each pod of cp's etcd that a StatefulSet made and that goes.
func end(ctx context.Context, c client.Client, namespace, cp string, goes func(*corev1.Pod) bool) error {
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels(etcd.PodLabels(cp))); err != nil {
		return err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if owner := metav1.GetControllerOfNoCopy(pod); owner == nil || owner.Kind != "StatefulSet" || !goes(pod) {
			continue
		}
		if err := client.IgnoreNotFound(c.Delete(ctx, pod, client.GracePeriodSeconds(0))); err != nil {
			return err
		}
	}
	return nil
}
