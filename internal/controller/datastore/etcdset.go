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

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/podstatus"
)

// etcdSet is the StatefulSet of an etcd with what is on record on it.
type etcdSet struct {
	*appsv1.StatefulSet
	records etcd.Records
	// wanted is how many members there are to be.
	wanted int32
}

// etcdSetOf fails where a record cannot be read: taken for none, a tenant that runs would be one that never began.
func etcdSetOf(set *appsv1.StatefulSet) (*etcdSet, error) {
	records, unread := etcd.RecordsOf(set)
	_, unborn := etcd.BirthOf(set)
	wanted, uncounted := etcd.WantedMembers(set)
	if err := errors.Join(unread, unborn, uncounted); err != nil {
		return nil, err
	}
	return &etcdSet{StatefulSet: set, records: records, wanted: wanted}, nil
}

// etcdOf is the StatefulSet under the name of cp's etcd, whoever controls it, and nil where there is none.
func etcdOf(ctx context.Context, c client.Reader, cp *lodiav1alpha1.ControlPlane) (*appsv1.StatefulSet, error) {
	set := &appsv1.StatefulSet{}
	name := contract.EtcdName(cp.Name)
	if err := c.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, set); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read StatefulSet %s: %w", name, err)
	}
	return set, nil
}

// ownEtcd is nil where cp has no StatefulSet of etcd, or another owner's has its name.
func ownEtcd(ctx context.Context, c client.Reader, cp *lodiav1alpha1.ControlPlane) (*appsv1.StatefulSet, error) {
	set, err := etcdOf(ctx, c, cp)
	if err != nil || set == nil || !metav1.IsControlledBy(set, cp) {
		return nil, err
	}
	return set, nil
}

// etcdPods lists the pods of cp's etcd. The cache holds no more of one than the members' controller reads.
func etcdPods(ctx context.Context, c client.Reader, cp *lodiav1alpha1.ControlPlane) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(cp.Namespace), client.MatchingLabels(etcd.PodLabels(cp.Name))); err != nil {
		return nil, fmt.Errorf("list the pods of StatefulSet %s: %w", contract.EtcdName(cp.Name), err)
	}
	return pods.Items, nil
}

// memberToAsk is the pod that says which members the etcd of set has, and nil where none has an address.
// It is of the first member that serves by the last answer on record, or else of any, since one without a quorum lists them, too.
func memberToAsk(ctx context.Context, c client.Reader, cp *lodiav1alpha1.ControlPlane, set *etcdSet) (*corev1.Pod, error) {
	pods, err := etcdPods(ctx, c, cp)
	if err != nil {
		return nil, err
	}
	pods = slices.DeleteFunc(pods, func(pod corev1.Pod) bool { return !metav1.IsControlledBy(&pod, set) || pod.Status.PodIP == "" })
	if len(pods) == 0 {
		return nil, nil
	}
	serves := func(pod *corev1.Pod) bool {
		return slices.ContainsFunc(set.says().Members, func(m etcd.MemberSays) bool { return m.Serves && m.Pod == pod.UID })
	}
	slices.SortFunc(pods, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return &pods[max(0, slices.IndexFunc(pods, func(pod corev1.Pod) bool { return serves(&pod) }))], nil
}

func (e *etcdSet) ready() int32 { return min(e.Status.ReadyReplicas, e.wanted) }

// updated is nil while the status is of an older template, by which a class edit would free its slot before any member rolls.
func (e *etcdSet) updated() *int32 {
	s := e.Status
	if s.ObservedGeneration != e.Generation {
		return nil
	}
	// A StatefulSet has no count of the members that are both updated and available, so each one of an older revision is taken for available.
	return new(max(0, min(s.UpdatedReplicas, s.AvailableReplicas-(s.Replicas-s.UpdatedReplicas))))
}

func (e *etcdSet) rolledOut() bool {
	updated := e.updated()
	return updated != nil && *updated == e.wanted
}

func (e *etcdSet) rollout() *Rollout {
	return &Rollout{
		Revision: etcd.Revision(e.StatefulSet),
		Count:    lodiav1alpha1.RolloutCount{DesiredReplicas: new(e.wanted), ReadyReplicas: new(e.ready()), UpdatedReplicas: e.updated()},
	}
}

func (e *etcdSet) says() etcd.Says { return ptr.Deref(e.records.Says, etcd.Says{}) }

// inPlace says whether each wanted member votes and serves in a pod of the newest template.
// A status that is behind it names an older revision as the newest.
func (e *etcdSet) inPlace() bool {
	members, newest := e.says().Members, e.Status.UpdateRevision
	return e.Status.ObservedGeneration == e.Generation && newest != "" && len(members) >= int(e.wanted) &&
		!slices.ContainsFunc(members[:e.wanted], func(m etcd.MemberSays) bool { return !m.Votes || !m.Serves || m.Revision != newest })
}

// readiness is DatastoreReady by the records, with what unstarted has found.
func (e *etcdSet) readiness(missing []string, unstarted string) metav1.Condition {
	if !e.DeletionTimestamp.IsZero() {
		return notReady(lodiav1alpha1.ReasonProvisioning, fmt.Sprintf("StatefulSet %s is being deleted", e.Name))
	}
	if len(missing) > 0 {
		return notReady(lodiav1alpha1.ReasonProvisioning, fmt.Sprintf("Secrets StatefulSet %s mounts do not exist: %s", e.Name, strings.Join(missing, ", ")))
	}
	says := e.says()
	// One member that serves shows a quorum, since it has answered a read through it.
	quorum := slices.ContainsFunc(says.Members, func(m etcd.MemberSays) bool { return m.Serves })
	ready := quorum && e.records.Formed != nil
	serving, lines := 0, []string{}
	if says.Waits != "" {
		lines = append(lines, says.Waits)
	}
	for i, m := range says.Members {
		if m.Serves && i < int(e.wanted) {
			serving++
		}
		if m.Says != "" && !ready {
			lines = append(lines, "Pod "+m.Name+": "+m.Says)
		}
	}
	if unstarted != "" {
		lines = append(lines, unstarted)
	}
	message := func(has string) string {
		head := fmt.Sprintf("StatefulSet %s has %s%d of %d members serving", e.Name, has, serving, e.wanted)
		return strings.Join(slices.Insert(lines, 0, head), "; ")
	}
	switch {
	case e.records.Formed == nil:
		return notReady(lodiav1alpha1.ReasonProvisioning, message(""))
	case !quorum:
		return notReady(lodiav1alpha1.ReasonQuorumLost, message(""))
	case slices.Contains(says.Alarms, etcdserverpb.AlarmType_NOSPACE.String()):
		return notReady(lodiav1alpha1.ReasonSpaceExceeded, fmt.Sprintf(
			"StatefulSet %s is at its quota of %s and takes only reads and deletes: Lodia frees what is no longer in use; if this stays, make room or raise the quota: https://docs.lodia.io/runbooks/etcd-full/",
			e.Name, etcd.Quota(e.StatefulSet)))
	}
	return metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, Message: message("quorum, ")}
}

// unstartedOf names a member of set that does not start, and why.
func unstartedOf(set *appsv1.StatefulSet, pods []corev1.Pod) string {
	for i := range pods {
		if why := podstatus.Unstarted(&pods[i]); why != "" && pods[i].DeletionTimestamp.IsZero() {
			return "pod " + pods[i].Name + " " + why
		}
	}
	// No condition of a StatefulSet quotes why a pod of it is refused.
	if want := int(ptr.Deref(set.Spec.Replicas, 1)); len(pods) < want {
		return fmt.Sprintf("StatefulSet %s has %d of %d pods: see its events", set.Name, len(pods), want)
	}
	return ""
}

// sigkill is how etcd ends where memory killed it, since its helper ends with 128 and the number of a signal that it did not send.
// The reason OOMKilled does not always stand beside it
// (https://github.com/containerd/containerd/blob/v2.4.4/internal/cri/server/events.go#L194-L234).
const sigkill = 137

// etcdMemory is the least memory limit of the containers of etcd in pods, zero without one, and whether memory killed one of them since.
// Of the ends of a container its pod keeps the last alone
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/kubelet_pods.go#L2920-L2973).
func etcdMemory(pods []corev1.Pod, since time.Time) (limit int64, killed bool) {
	for i := range pods {
		for _, c := range pods[i].Spec.Containers {
			if own := c.Resources.Limits.Memory().Value(); c.Name == etcd.ContainerName && own > 0 && (limit == 0 || own < limit) {
				limit = own
			}
		}
		for _, status := range pods[i].Status.ContainerStatuses {
			for _, state := range []corev1.ContainerState{status.State, status.LastTerminationState} {
				end := state.Terminated
				killed = killed || status.Name == etcd.ContainerName && end != nil && end.ExitCode == sigkill && !end.FinishedAt.Time.Before(since)
			}
		}
	}
	return limit, killed
}
