// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

// say is what a StatefulSet with these records is to have on record of its members.
func say(r *reading, records etcd.Records) *etcd.Says {
	member := etcd.MemberSays{Name: r.podName()}
	if r.pod != nil {
		member.Pod, member.Revision = r.pod.UID, r.pod.Labels[appsv1.ControllerRevisionHashLabelKey]
	}
	if r.page != nil {
		member.State = r.page.State
	}
	said := &etcd.Says{Cluster: r.cluster(), Waits: waits(r, records)}
	if r.answer != nil {
		member.ID, member.Votes, member.Serves = &r.answer.Member, !r.answer.Learner, r.answer.NotRead == nil
		said.Alarms = r.answer.Alarms
	}
	if !member.Serves {
		member.Says = unserved(r)
	}
	said.Members = []etcd.MemberSays{member}
	if records.Says != nil {
		said.Started = records.Says.Started
	}
	return said
}

// unserved says why the member does not serve, to follow its name.
func unserved(r *reading) string {
	switch {
	case r.pod == nil:
		return ""
	case r.answer != nil:
		return "its etcd reads nothing through the quorum: " + why(r.answer.NotRead)
	case r.says(etcdpage.StateRuns):
		return "its etcd does not answer: " + why(r.unasked)
	case r.page != nil && r.page.Failed != "":
		return apistatus.Line(r.page.Failed)
	case r.page != nil && r.page.Waits != "":
		return "it waits for " + apistatus.Line(r.page.Waits)
	case r.page != nil:
		return ""
	}
	unpaged := "its page does not answer: " + why(r.unpaged)
	i := slices.IndexFunc(r.pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool { return c.Name == etcd.ContainerName })
	if i < 0 {
		return unpaged
	}
	switch state, last := r.pod.Status.ContainerStatuses[i].State, r.pod.Status.ContainerStatuses[i].LastTerminationState.Terminated; {
	case state.Terminated != nil:
		return lastWords(state.Terminated)
	case last == nil:
		return unpaged
	case state.Running != nil:
		return unpaged + "; before that " + lastWords(last)
	default:
		return lastWords(last)
	}
}

// lastWords are of a container's end, by the helper's termination message where it left one.
func lastWords(end *corev1.ContainerStateTerminated) string {
	var page etcdpage.Page
	if json.Unmarshal([]byte(end.Message), &page) != nil || page.Ended == nil {
		return fmt.Sprintf("its container ended with the code %d: %s", end.ExitCode, apistatus.Line(end.Reason))
	}
	switch ended := page.Ended; {
	case ended.Who == etcdpage.EndedHelper:
		return "its helper ended: " + apistatus.Line(ended.Reason)
	case ended.Code != nil:
		return fmt.Sprintf("its etcd ended with the code %d", *ended.Code)
	default:
		return fmt.Sprintf("the signal %d ended its etcd", ended.Signal)
	}
}

// why reads the same for a read that etcd gives up after 7 s and for one that the pass does, since either may come first.
func why(err error) string {
	if errors.Is(err, rpctypes.ErrTimeout) {
		err = context.DeadlineExceeded
	}
	if answer, ok := status.FromError(err); ok {
		err = errors.New(answer.Message())
	}
	return apistatus.Why(err)
}

// waits says what keeps the tenant from a member that serves the cluster on record, and is empty where nothing does, also under a pod of an older template.
func waits(r *reading, records etcd.Records) string {
	pod, claim, set := "Pod "+r.podName(), "PersistentVolumeClaim "+r.claimName(), "StatefulSet "+r.set.Name
	cluster, formed, start := r.cluster(), records.Formed, records.Seeding
	expected := cluster != nil && (formed != nil && formed.Cluster == *cluster || formed == nil && r.madeBy(start, *cluster) != "")
	switch {
	case r.pod == nil:
		return fmt.Sprintf("%s has no %s yet", set, pod)
	case r.claimEnds():
		return fmt.Sprintf("%s is marked for deletion, and its data goes with %s: save the data before the pod ends", claim, pod)
	case expected && r.unnoted():
		return fmt.Sprintf("%s is not ready until its helper has written its note: %s", pod, apistatus.Line(r.page.Failed))
	case expected && formed != nil:
		if r.wanted > 1 {
			return fmt.Sprintf("%s is to have %d members, and this version of Lodia runs one", set, r.wanted)
		}
		return ""
	case cluster != nil && formed != nil:
		return fmt.Sprintf("%s serves the etcd cluster %s, and the one on record is %s: put the data of that one back on %s", pod, cluster, formed.Cluster, claim)
	case cluster != nil && r.answer.NotListed != nil:
		return fmt.Sprintf("the etcd cluster %s goes on record once %s lists its members: %s", cluster, pod, why(r.answer.NotListed))
	case expected && r.page == nil:
		return fmt.Sprintf("%s begins a new etcd cluster, which goes on record once its page answers: %s", pod, why(r.unpaged))
	case expected:
		return pod + " begins a new etcd cluster"
	case cluster != nil:
		return fmt.Sprintf("%s serves the etcd cluster %s, which the start on record does not make: look where the data on %s comes from, and to go on with it delete %s alone", pod, cluster, claim, set)
	// @todo: a person deletes the pod until etcd-io/etcd#22525 is in the etcd that runs (todo.md).
	case r.answer != nil:
		return fmt.Sprintf("the etcd in %s answers, and reads nothing through its quorum: delete the pod if it stays so", pod)
	case r.page == nil:
		return pod + " does not answer"
	}
	switch state := r.page.State; state {
	case etcdpage.StateRuns:
		return fmt.Sprintf("the etcd in %s runs, and does not answer yet", pod)
	case etcdpage.StateForeign, etcdpage.StateNotListed, etcdpage.StateDataLost, etcdpage.StateUnwritable, etcdpage.StateUnreadable, etcdpage.StateFailed:
		if r.begun(start) == "" {
			return fmt.Sprintf("%s starts no etcd on %s, and says %s: a person has to look at the volume", pod, claim, state)
		}
	case "":
		return pod + " has not looked at its volume yet"
	case etcdpage.StateNoData, etcdpage.StateTried:
	default:
		return fmt.Sprintf("%s says %q, which this version of the operator does not know: its helper is newer, and a newer operator is awaited", pod, state)
	}
	switch {
	case start != nil && r.says(etcdpage.StateTried) && r.page.Tried != nil && slices.Contains(start.Words, r.page.Word) && !r.tried(r.page.Word):
		return fmt.Sprintf("%s would make the etcd cluster %s of its word, and the operator reckons %s, so the pod is not told to go: run both images of one release", pod, r.page.Tried.Cluster, r.reckoned(r.page.Word))
	case start != nil && r.word != nil && r.word.Again >= rewrites && !r.shown():
		return fmt.Sprintf("%s does not see its annotation %s: look at the kubelet of Node %s, or delete the pod", pod, lodiav1alpha1.EtcdStartAnnotation, r.pod.Spec.NodeName)
	case start != nil:
		return pod + " begins a new etcd cluster"
	case formed != nil:
		return lost(claim, formed.Cluster)
	case records.Born != nil:
		return lost(claim, *records.Born)
	default:
		return fmt.Sprintf("%s holds no data, and %s was created while the claim was there, so no etcd cluster begins: put the data back, or, to begin empty, pause the ControlPlane, delete the StatefulSet and its claims, and end the pause once the claims are gone", claim, set)
	}
}

func lost(claim string, cluster etcdpage.ID) string {
	return fmt.Sprintf("%s holds no data of the etcd cluster %s, and Lodia begins no empty one in its place: a person has to put the data back", claim, cluster)
}
