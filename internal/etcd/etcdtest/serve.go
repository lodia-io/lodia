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
	"strings"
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
	in.HelperImage, in.EtcdImage = cmp.Or(in.HelperImage, "registry.example/lodia-etcd:test"), cmp.Or(in.EtcdImage, versions.EtcdImage)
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

// SetupWithManager has mgr serve every StatefulSet of etcd through c, as it appears and whenever its spec changes.
// It leaves one that a test has served since as that test wants it, until the spec changes.
func SetupWithManager(mgr ctrl.Manager, c client.Client) error {
	return ctrl.NewControllerManagedBy(mgr).Named("etcd-stand-in").For(&appsv1.StatefulSet{}).Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		cp, ok := strings.CutSuffix(req.Name, contract.EtcdName(""))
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
		// The status is the last that a pass writes, so one that broke off comes again.
		if controlPlaneOf(set, cp) == nil || set.Status.ObservedGeneration == set.Generation {
			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, serve(ctx, c, req.Namespace, cp)
	}))
}

// serving lets a test that has served an etcd find no pass of a manager on its way over that.
var serving sync.Mutex

// Serve writes, for the StatefulSet of cp's etcd, what its members leave at rest: each runs the newest template and serves the cluster on record.
// It makes the pods with their claims, and replaces the pods of an older template.
// An option has it otherwise, and a later call without that option takes it back.
// A StatefulSet that is being deleted stays as it is.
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
// Once a node takes it, a new pod with another UID stands in its place, where a real one would stay.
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

// Says is the line in etcd-says on a member that does not serve, in place of the members' controller's usual one.
// One whose pod is there and does not run has none without it, though that controller has one for it, too.
func Says(ordinal int, line string) Option {
	return func(s *situation) { s.of(ordinal).says = line }
}

// Waits is the line in etcd-says on what the members' controller waits for, in place of its usual one.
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
// A manager of SetupWithManager replaces them as soon as the template changes, so beside one there is none to leave.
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
	// quorum says that a read through it is answered.
	quorum bool
}

// member is one as the options have it and, from pod on, as look finds it.
type member struct {
	down, older       bool
	unscheduled, says string
	waiting           *corev1.ContainerStateWaiting
	ended             *corev1.ContainerStateTerminated

	// pod is the one that stands, if any: it stays, or it goes and another is made, unless the claim is being deleted.
	pod                    *corev1.Pod
	stays, made, claimEnds bool
	votes, answers, serves bool
}

func (s *situation) of(ordinal int) *member {
	if s.members[ordinal] == nil {
		s.members[ordinal] = &member{}
	}
	return s.members[ordinal]
}

func (m *member) runs() bool { return (m.stays || m.made) && m.unscheduled == "" && m.waiting == nil }

func (m *member) node() string {
	if m.unscheduled != "" {
		return ""
	}
	return node
}

func serve(ctx context.Context, c client.Client, namespace, cp string, options ...Option) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		s := &situation{members: map[int]*member{}}
		for _, option := range options {
			option(s)
		}
		return s.write(ctx, c, namespace, cp)
	})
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
	revision, err := revisionOf(set)
	if err != nil {
		return err
	}
	if err := s.possible(set, records, wanted); err != nil {
		return err
	}
	replicas, err := s.look(ctx, c, set, cp, revision, records, wanted)
	if err != nil {
		return err
	}
	scaled := set.DeepCopy()
	scaled.Spec.Replicas = &replicas
	if records.Formed != nil {
		var stay []string
		for i := range int(replicas) {
			stay = append(stay, contract.EtcdPodName(cp, i))
		}
		records.Formed.Voters = slices.DeleteFunc(records.Formed.Voters, func(v etcd.Voter) bool { return !slices.Contains(stay, v.Name) })
		if err := records.Write(scaled); err != nil {
			return err
		}
	}
	if err := record(ctx, c, scaled, set); err != nil {
		return err
	}
	pods, err := s.pods(ctx, c, scaled, cp, revision)
	if err != nil {
		return err
	}
	if records, err = s.records(records, scaled, owner); err != nil {
		return err
	}
	written := scaled.DeepCopy()
	if err := records.Write(written); err != nil {
		return err
	}
	if err := record(ctx, c, written, scaled); err != nil || s.unobserved {
		return err
	}
	before := written.DeepCopy()
	written.Status = counted(written, revision, pods)
	return report(ctx, c, written, before)
}

// controlPlaneOf is nil for a StatefulSet of another.
func controlPlaneOf(set *appsv1.StatefulSet, cp string) *metav1.OwnerReference {
	owner := metav1.GetControllerOf(set)
	if owner == nil || owner.Kind != "ControlPlane" || owner.Name != cp {
		return nil
	}
	return owner
}

// possible refuses options that no cluster could show, or that would read as something else than they are named.
func (s *situation) possible(set *appsv1.StatefulSet, records etcd.Records, wanted int32) error {
	for ordinal, m := range s.members {
		switch pod := set.Name + "-" + strconv.Itoa(ordinal); {
		case ordinal >= int(wanted):
			return fmt.Errorf("StatefulSet %s has no member %d: %d are wanted", set.Name, ordinal, wanted)
		case m.unscheduled != "" && (m.down || m.waiting != nil || m.ended != nil):
			return fmt.Errorf("no node takes Pod %s, so it has no container that runs, waits or has ended", pod)
		case m.down && m.waiting != nil:
			return fmt.Errorf("the container of Pod %s waits, so it has no etcd that could be down", pod)
		case m.waiting != nil && m.waiting.Reason == "CrashLoopBackOff" && m.ended == nil:
			return fmt.Errorf("the container of Pod %s waits for its next start, and has not ended: add Ended", pod)
		}
	}
	switch {
	case s.quorumLost && records.Formed == nil:
		return fmt.Errorf("StatefulSet %s has no etcd cluster on record that could lose its quorum: serve it first", set.Name)
	case s.unobserved && set.Status.ObservedGeneration == set.Generation:
		return fmt.Errorf("the status of StatefulSet %s is of its newest generation: change its spec first", set.Name)
	}
	return nil
}

// look reads the pods, finds who votes, answers and serves, and returns how many replicas there are to be.
// Before a cluster is on record its one voter is member 0, which begins it.
// Who answers beside a quorum joins, and replicas goes down only while those that stay have one, too.
func (s *situation) look(ctx context.Context, c client.Client, set *appsv1.StatefulSet, cp, revision string, records etcd.Records, wanted int32) (int32, error) {
	replicas := max(wanted, ptr.Deref(set.Spec.Replicas, 1))
	for i := range int(replicas) {
		m, name := s.of(i), contract.EtcdPodName(cp, i)
		if err := s.find(ctx, c, set, cp, revision, i); err != nil {
			return 0, err
		}
		m.votes, m.answers = i == 0, m.runs() && !m.down
		if records.Formed != nil {
			m.votes = slices.ContainsFunc(records.Formed.Voters, func(v etcd.Voter) bool { return v.Name == name })
		}
	}
	s.quorum = s.majority(replicas)
	if s.quorum && s.majority(wanted) {
		replicas = wanted
	}
	answered := false
	for i := range int(replicas) {
		m := s.of(i)
		m.serves = m.answers && s.quorum
		m.votes = m.votes || m.serves
		m.answers = m.answers && m.votes
		answered = answered || m.answers
		if m.serves && m.says != "" {
			return 0, fmt.Errorf("member %d of StatefulSet %s serves, and etcd-says has no line on such a one", i, set.Name)
		}
	}
	if s.full && !answered {
		return 0, fmt.Errorf("no member of StatefulSet %s answers and could name an alarm", set.Name)
	}
	return replicas, nil
}

// majority says that more than half of the voters among the first n members answer
// (https://github.com/etcd-io/raft/blob/v3.7.0/quorum/majority.go#L190).
func (s *situation) majority(n int32) bool {
	voters, answer := 0, 0
	for i := range int(n) {
		if m := s.of(i); m.votes {
			voters++
			if m.answers {
				answer++
			}
		}
	}
	return 2*answer > voters && !s.quorumLost
}

// find reads the pod of a member, and whether it stays or another is made.
// One stays only where it can come to say what the member says.
func (s *situation) find(ctx context.Context, c client.Client, set *appsv1.StatefulSet, cp, revision string, ordinal int) error {
	m, pod := s.of(ordinal), &corev1.Pod{}
	err := c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: contract.EtcdPodName(cp, ordinal)}, pod)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	if err == nil && metav1.IsControlledBy(pod, set) {
		m.pod = pod
		hasRun := slices.ContainsFunc(pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool {
			return c.State.Running != nil || c.LastTerminationState.Terminated != nil
		})
		newest := pod.Labels[appsv1.ControllerRevisionHashLabelKey] == revision
		m.stays = pod.DeletionTimestamp.IsZero() && pod.Spec.NodeName == m.node() && (m.waiting == nil || m.ended != nil || !hasRun) &&
			(s.unobserved || newest != m.older)
	}
	claim := &corev1.PersistentVolumeClaim{}
	if err := client.IgnoreNotFound(c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: contract.EtcdClaimName(cp, ordinal)}, claim)); err != nil {
		return err
	}
	m.claimEnds = !claim.DeletionTimestamp.IsZero()
	switch {
	case m.stays, s.unobserved && m.pod == nil:
		return nil
	case s.unobserved, m.older:
		return fmt.Errorf("no Pod %s-%d stands so, and the StatefulSet controller makes none of an older template: serve it so before the template changes", set.Name, ordinal)
	}
	m.made = !m.claimEnds
	return nil
}

// record writes as the members' controller does, and sends nothing where nothing changes.
func record(ctx context.Context, c client.Client, written, read *appsv1.StatefulSet) error {
	if reflect.DeepEqual(written, read) {
		return nil
	}
	return c.Patch(ctx, written, client.MergeFromWithOptions(read, client.MergeFromWithOptimisticLock{}), client.FieldOwner(members.FieldManager))
}

// pods has the pods stand as look has found them, and returns them.
func (s *situation) pods(ctx context.Context, c client.Client, set *appsv1.StatefulSet, cp, revision string) ([]*corev1.Pod, error) {
	replicas := int(*set.Spec.Replicas)
	if err := end(ctx, c, set.Namespace, cp, func(pod *corev1.Pod) bool {
		ordinal, err := strconv.Atoi(pod.Labels[appsv1.PodIndexLabel])
		return !metav1.IsControlledBy(pod, set) || err == nil && ordinal >= replicas && !s.unobserved
	}); err != nil {
		return nil, err
	}
	var pods []*corev1.Pod
	for i := range replicas {
		m := s.of(i)
		if m.pod != nil && !m.stays {
			if err := client.IgnoreNotFound(c.Delete(ctx, m.pod, client.GracePeriodSeconds(0))); err != nil {
				return nil, err
			}
			m.pod = nil
		}
		if m.made {
			var err error
			if m.pod, err = standing(ctx, c, set, revision, i, m.node()); err != nil {
				return nil, err
			}
		}
		if m.pod == nil {
			continue
		}
		before := m.pod.DeepCopy()
		m.tell()
		if err := report(ctx, c, m.pod, before); err != nil {
			return nil, err
		}
		pods = append(pods, m.pod)
	}
	return pods, nil
}

func (m *member) tell() {
	pod := m.pod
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
	container.Name, container.Image, container.Ready, container.Started = spec.Name, spec.Image, m.serves, new(m.runs())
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

// records are those on record with what the members say.
// A cluster goes on record with member 0, and each other member with its first answer through the quorum.
func (s *situation) records(r etcd.Records, set *appsv1.StatefulSet, owner *metav1.OwnerReference) (etcd.Records, error) {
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
	says := &etcd.Says{Waits: cmp.Or(s.waits, s.awaited(set, cp))}
	if r.Says != nil {
		says.Started = r.Says.Started
	}
	var voters []etcd.Voter
	for i := range int(*set.Spec.Replicas) {
		m, said := s.of(i), etcd.MemberSays{Name: contract.EtcdPodName(cp, i)}
		if m.pod != nil {
			said.Pod, said.Revision = m.pod.UID, m.pod.Labels[appsv1.ControllerRevisionHashLabelKey]
		}
		said.State, said.Says = m.unserved(s.quorum)
		said.Says, said.Serves = cmp.Or(m.says, said.Says), m.serves
		voter := etcd.Voter{Name: said.Name, ID: idOf("member", said.Name)}
		if on := slices.IndexFunc(known, func(v etcd.Voter) bool { return v.Name == said.Name }); on >= 0 {
			voter = known[on]
		}
		if m.votes {
			voters = append(voters, voter)
		}
		// Without a quorum nobody lists the members that do not answer.
		if m.answers || m.votes && s.quorum {
			said.ID, said.Votes = &voter.ID, true
		}
		if m.answers && s.full {
			says.Alarms = []string{etcdserverpb.AlarmType_NOSPACE.String()}
		}
		says.Members = append(says.Members, said)
	}
	r.Says = says
	if !s.quorum {
		return r, nil
	}
	says.Cluster = &cluster
	if r.Formed == nil {
		if birth != nil {
			from = birth.From
			says.Started = &etcd.Started{Cluster: cluster, From: from, Member: first, Word: word}
		}
		minor, _ := versions.Minor(versions.EtcdVersion)
		r.Formed, r.Seeding = &etcd.Formed{Cluster: cluster, From: from, Minor: minor}, nil
		r.Born = cmp.Or(r.Born, &cluster)
	}
	r.Formed.Voters = voters
	return r, nil
}

// unserved is the state on the page of a member whose pod runs, and the line on it while it does not serve, worded as in internal/etcd/members, says.go.
// Without a quorum no etcd runs in a pod that has yet to join.
func (m *member) unserved(quorum bool) (state etcdpage.State, says string) {
	switch {
	case !m.runs():
		return "", ""
	case m.serves:
		return etcdpage.StateRuns, ""
	case m.answers:
		return etcdpage.StateRuns, "its etcd reads nothing through the quorum: timed out"
	case m.votes || quorum:
		return etcdpage.StateRuns, "its etcd does not answer: timed out"
	default:
		return etcdpage.StateNoData, "it waits for a word"
	}
}

// awaited is what the members' controller waits for, by member 0 and worded as in internal/etcd/members, says.go.
func (s *situation) awaited(set *appsv1.StatefulSet, cp string) string {
	pod := contract.EtcdPodName(cp, 0)
	switch m := s.of(0); {
	case m.pod != nil && m.claimEnds && *set.Spec.Replicas == 1:
		return fmt.Sprintf("PersistentVolumeClaim %s is marked for deletion, and its data goes with Pod %s: save the data before the pod ends", contract.EtcdClaimName(cp, 0), pod)
	case s.quorum:
		return ""
	case m.answers:
		return fmt.Sprintf("the etcd in Pod %s answers, and reads nothing through its quorum: delete the pod if it stays so", pod)
	case m.runs():
		return fmt.Sprintf("the etcd in Pod %s runs, and does not answer yet", pod)
	case m.pod != nil:
		return fmt.Sprintf("Pod %s does not answer", pod)
	default:
		return fmt.Sprintf("StatefulSet %s has no Pod %s yet", set.Name, pod)
	}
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
