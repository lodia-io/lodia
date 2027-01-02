// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"time"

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
func say(r *reading, m memory, now time.Time, records etcd.Records, waits string) *etcd.Says {
	said := &etcd.Says{Waits: cmp.Or(apart(r, m, now), waits)}
	if r.quorum != nil {
		said.Cluster = &r.quorum.cluster
	}
	for i, read := range r.members {
		if !r.isWanted(i) && read.pod == nil && r.listed(i) == nil && !r.onRecord(i) {
			continue
		}
		member := etcd.MemberSays{Name: r.podName(i)}
		if read.pod != nil {
			member.Pod, member.Revision = read.pod.UID, read.pod.Labels[appsv1.ControllerRevisionHashLabelKey]
		}
		if read.page != nil {
			member.State = read.page.State
		}
		if answer := read.answer; answer != nil {
			member.ID, member.Votes, member.Serves = &answer.Member, !answer.Learner && !r.removed(i), answer.NotRead == nil
			for _, alarm := range answer.Alarms {
				said.Alarms = append(said.Alarms, alarm.Type)
			}
		}
		if !member.Serves {
			member.Says = r.unserved(i, m, now)
		}
		said.Members = append(said.Members, member)
	}
	slices.Sort(said.Alarms)
	said.Alarms = slices.Compact(said.Alarms)
	if records.Says != nil {
		said.Started = records.Says.Started
	}
	return said
}

// unserved says why the member does not serve, to follow its name.
func (r *reading) unserved(i int, m memory, now time.Time) string {
	read := r.members[i]
	switch {
	case read.pod == nil:
		return ""
	case r.removed(i):
		return fmt.Sprintf("its etcd runs the member %s, which the cluster has removed, and it ends by itself", read.answer.Member)
	case read.answer != nil && read.answer.Learner:
		return "its etcd is a learner, which votes once it holds all"
	// @todo: a person deletes the pod until etcd-io/etcd#22524 is mended in the etcd that runs, or Lodia does (todo.md).
	case read.answer != nil && lasts(m.members[i].alone, alone, now):
		return "its etcd reads nothing through the quorum that the others have: delete the pod"
	case read.answer != nil:
		return "its etcd reads nothing through the quorum: " + why(read.answer.NotRead)
	case r.unready(i):
		return r.astray(i)
	case r.says(i, etcdpage.StateRuns):
		return "its etcd does not answer: " + why(read.unasked)
	case read.page != nil && read.page.Failed != "":
		return apistatus.Line(read.page.Failed)
	case read.page != nil && read.page.Waits != "":
		return "it waits for " + apistatus.Line(read.page.Waits)
	case read.page != nil:
		return ""
	}
	unpaged := "its page does not answer: " + why(read.unpaged)
	at := slices.IndexFunc(read.pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool { return c.Name == etcd.ContainerName })
	if at < 0 {
		return unpaged
	}
	switch state, last := read.pod.Status.ContainerStatuses[at].State, read.pod.Status.ContainerStatuses[at].LastTerminationState.Terminated; {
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

func (r *reading) pod(i int) string { return "Pod " + r.podName(i) }

func (r *reading) claim(i int) string { return "PersistentVolumeClaim " + r.claimName(i) }

// apart names two voters that do not reach each other, though the quorum holds.
func apart(r *reading, m memory, now time.Time) string {
	for i := range r.members {
		for j := i + 1; j < len(r.members); j++ {
			if lasts(m.apart[i][j], unconnected, now) {
				return fmt.Sprintf("the etcds of %s and %s have held no connection to each other for 2m: look at the network between Node %s and Node %s", r.pod(i), r.pod(j), r.members[i].pod.Spec.NodeName, r.members[j].pod.Spec.NodeName)
			}
		}
	}
	return ""
}

// refusing names the voters that have refused a newcomer for a while, and is empty before.
func refusing(r *reading, m memory, now time.Time) string {
	voters := r.which(r.serves)
	if !lasts(m.refused, unconnected, now) || len(voters) < 2 {
		return ""
	}
	// @todo: a person starts one of the two again until etcd-io/etcd#22480 is mended (todo.md).
	return fmt.Sprintf("the etcds of %s and %s have refused a new member as unhealthy for 2m: delete one of the two pods", r.pod(voters[0]), r.pod(voters[1]))
}

// stray is of a list that names a member somewhere else than at the address of a pod, beside which nothing is certain.
func (r *reading) stray() string {
	if r.quorum == nil || r.quorum.stray == "" {
		return ""
	}
	return fmt.Sprintf("the etcd cluster %s lists a member at %s, which is no pod of StatefulSet %s: remove that member from the cluster", r.quorum.cluster, r.quorum.stray, r.set.Name)
}

// joining says why a member that is to vote does not yet.
func (r *reading) joining(i int) string {
	m := r.members[i]
	switch {
	case m.pod == nil:
		return fmt.Sprintf("StatefulSet %s has no %s yet", r.set.Name, r.pod(i))
	case m.word != nil && m.page != nil && m.word.Again >= rewrites && !r.shown(i):
		return r.unheard(i)
	case r.says(i, etcdpage.StateUnwritable):
		return r.unwrites(i)
	case r.holds(i) && r.unfit(i) != "":
		return fmt.Sprintf("%s holds all that the etcd cluster has, and gets no vote, since %s", r.pod(i), r.unfit(i))
	}
	return r.pod(i) + " joins the etcd cluster"
}

// leaving says what a member waits for that is to go.
func (r *reading) leaving(i int, m memory, now time.Time) string {
	is, why, only := r.pod(i)+" is not wanted", r.anew(i, m, now), r.votes(i) && len(r.which(r.votes)) == 1
	switch {
	case why == claimEnding && only:
		return r.goesWithPod(i)
	case why != "" && only:
		return r.onlyOne(i, why)
	case why != "":
		is = fmt.Sprintf("%s is to be made anew, since %s", r.pod(i), why)
	case r.calledOff(i):
		is = r.pod(i) + " is listed by an add that was called off"
	}
	at, ails := 0, r.unsound(0)
	switch others := r.others(i); {
	case r.isSpare(i) && ails != "":
	case r.last(i) && len(others) > 0:
		at, ails = others[0], r.unkept(others[0])
	default:
		return is + ", and leaves the etcd cluster once the others serve"
	}
	if lost := r.bereft(at, m, now); lost != "" && !r.taken(at) {
		ails = string(lost) + ", and no Node takes the pod with a new volume"
	}
	return cmp.Or(r.unclaimed(at), fmt.Sprintf("%s, and leaves the etcd cluster once %s is healthy again: %s", is, r.pod(at), ails))
}

// armed is of an alarm that only a former member could have lifted.
func (r *reading) armed(alarm etcd.Alarm) string {
	return fmt.Sprintf("the alarm %s of the member %s, which has left the etcd cluster, is to be disarmed", alarm.Type, alarm.Member)
}

// onlyOne is of the last voter, which is never made anew.
func (r *reading) onlyOne(i int, why reason) string {
	return fmt.Sprintf("%s runs the only member of the etcd cluster, and %s: a person has to look at it", r.pod(i), why)
}

// stranded is a member that lost its node or its volume and that no other node takes, and empty for any other.
// The only voter is never made anew, so it is told at once of its volume.
func (r *reading) stranded(i int, m memory, now time.Time) string {
	why, only := r.bereft(i, m, now), r.votes(i) && len(r.which(r.votes)) == 1
	switch {
	case only && r.volumeGone(i):
		return r.onlyOne(i, volumeLost)
	case why == "" || r.taken(i):
		return ""
	case only:
		return r.onlyOne(i, why)
	}
	return fmt.Sprintf("%s is to be made anew, since %s, and waits for a Node that takes it with a new volume", r.pod(i), why)
}

// unclaimed is a voter whose claim object is gone under its pod, and empty for any other.
// The next pod gets another volume, so nobody but a person ends this one.
// Of two voters it has to stay, since the other alone is no quorum.
func (r *reading) unclaimed(i int) string {
	switch voters := r.which(r.counts); {
	case r.members[i].claim != nil || r.members[i].pod == nil || !r.counts(i):
		return ""
	case len(voters) == 1:
		return fmt.Sprintf("%s is gone, and its data goes with %s: save the data before the pod ends", r.claim(i), r.pod(i))
	case len(voters) == 2:
		return fmt.Sprintf("%s is gone, and its data goes with %s: keep the pod until three members vote, when the member can be made anew, or save the data first", r.claim(i), r.pod(i))
	}
	return fmt.Sprintf("%s is gone, and its data goes with %s: delete the pod while the other members serve, and Lodia makes the member anew", r.claim(i), r.pod(i))
}

// rolling is empty where nobody answers, since what the quorum misses is to be told there.
func (r *reading) rolling(i int) string {
	going := r.which(func(j int) bool { return r.members[j].pod != nil && !r.live(j) })
	unclaimed := r.which(func(j int) bool { return r.unclaimed(j) != "" })
	unmeasured := r.which(func(j int) bool { return r.serves(j) && !r.measured(j) && j != i })
	switch {
	case len(unclaimed) > 0:
		return r.unclaimed(unclaimed[0])
	case r.quorum == nil:
		return ""
	case len(going) > 0:
		return fmt.Sprintf("%s is of an older template, and is not evicted before %s has ended", r.pod(i), r.pod(going[0]))
	case r.astray(i) != "":
		return fmt.Sprintf("%s is of an older template, and is not evicted while %s", r.pod(i), r.astray(i))
	case r.full() && !r.grows(i):
		return r.pod(i) + " is of an older template, and is not evicted while the etcd database has no space left"
	case len(unmeasured) > 0:
		j := unmeasured[0]
		return fmt.Sprintf("%s is of an older template, and is not evicted while the metrics of %s cannot be read: %s", r.pod(i), r.pod(j), why(r.members[j].answer.Unmeasured))
	}
	return r.pod(i) + " is of an older template, and is evicted once the others have served and been connected for 45s"
}

// refused is empty before the eviction has been refused for a while.
func (r *reading) refused(i int, m memory, now time.Time) string {
	if !lasts(m.members[i].denied, denied, now) {
		return ""
	}
	return fmt.Sprintf("%s is of an older template, and its eviction has been refused for 10m: %s", r.pod(i), m.members[i].denial)
}

func (r *reading) stillThere(i int) string {
	return fmt.Sprintf("%s joins the etcd cluster once %s of a former member is gone", r.pod(i), r.claim(i))
}

func (r *reading) goesWithPod(i int) string {
	return fmt.Sprintf("%s is marked for deletion, and its data goes with %s: save the data before the pod ends", r.claim(i), r.pod(i))
}

func (r *reading) unheard(i int) string {
	return fmt.Sprintf("%s does not see its annotation %s: look at the kubelet of Node %s, or delete the pod", r.pod(i), lodiav1alpha1.EtcdStartAnnotation, r.members[i].pod.Spec.NodeName)
}

func (r *reading) unwrites(i int) string {
	return r.claim(i) + " cannot be written, and Lodia deletes it once it is 10m old"
}

func (r *reading) notNoted(i int) string {
	if !r.unnoted(i) {
		return ""
	}
	return fmt.Sprintf("%s is not ready until its helper has written its note: %s", r.pod(i), apistatus.Line(r.members[i].page.Failed))
}

// stuck is a member whose volume a person has to look at, and empty for any other.
func (r *reading) stuck(i int) string {
	switch {
	case r.says(i, etcdpage.StateUnwritable) && (r.heldData(i) || r.onRecord(i)) && !r.answered():
		return fmt.Sprintf("the volume of %s has held data, and shows nothing now and cannot be written: a person has to look at it", r.claim(i))
	case r.says(i, etcdpage.StateUnwritable) && r.toldToGo(i):
		return fmt.Sprintf("the new etcd cluster can be on the volume of %s, which shows nothing now and cannot be written: mend the volume, or delete the claim to begin another cluster", r.claim(i))
	case r.says(i, etcdpage.StateUnreadable), r.says(i, etcdpage.StateForeign), r.says(i, etcdpage.StateFailed):
		return fmt.Sprintf("%s starts no etcd on %s, and says %s: a person has to look at the volume", r.pod(i), r.claim(i), r.members[i].page.State)
	}
	return ""
}

// awaits says what keeps the cluster on record, or the first one, from answering.
func awaits(r *reading) string {
	set, formed, start := "StatefulSet "+r.set.Name, r.records.Formed, r.records.Seeding
	i := r.silent()
	switch {
	case r.torn:
		return fmt.Sprintf("the pods of %s serve two etcd clusters, and none of them is on record: look where the data on their volumes comes from", set)
	case r.members[i].pod == nil:
		return fmt.Sprintf("%s has no %s yet", set, r.pod(i))
	case r.claimEnds(i):
		return r.goesWithPod(i)
	case r.unclaimed(i) != "":
		return r.unclaimed(i)
	case start != nil && r.members[i].claim == nil && r.showsNothing(i):
		return fmt.Sprintf("%s is gone, and no etcd cluster begins without it: delete %s", r.claim(i), r.pod(i))
	case r.quorum != nil:
		return r.strange()
	// @todo: a person deletes the pod until etcd-io/etcd#22524 is mended in the etcd that runs (todo.md).
	case r.members[i].answer != nil:
		return fmt.Sprintf("the etcd in %s answers, and reads nothing through its quorum: delete the pod if it stays so", r.pod(i))
	case r.members[i].page == nil && r.outdated(i) && r.astray(i) != "":
		return fmt.Sprintf("%s of an older template does not answer, and is not replaced while %s", r.pod(i), r.astray(i))
	case r.members[i].page == nil:
		return r.pod(i) + " does not answer"
	case r.says(i, etcdpage.StateFailed) && r.begun(start) != "":
	case r.stuck(i) != "":
		return r.stuck(i)
	case r.says(i, etcdpage.StateUnwritable):
		return r.unwrites(i)
	}
	page, word := r.members[i].page, r.members[i].word
	switch page.State {
	case etcdpage.StateRuns:
		return fmt.Sprintf("the etcd in %s runs, and does not answer yet", r.pod(i))
	case etcdpage.StateNotListed, etcdpage.StateDataLost:
		return fmt.Sprintf("%s starts no etcd on %s, and says %s: a person has to look at the volume", r.pod(i), r.claim(i), page.State)
	case "":
		return r.pod(i) + " has not looked at its volume yet"
	case etcdpage.StateNoData, etcdpage.StateTried, etcdpage.StateFailed:
	default:
		return fmt.Sprintf("%s says %q, which this version of the operator does not know: its helper is newer, and a newer operator is awaited", r.pod(i), page.State)
	}
	switch {
	case start != nil && r.says(i, etcdpage.StateTried) && page.Tried != nil && slices.Contains(start.Words, page.Word) && !r.tried(page.Word):
		return fmt.Sprintf("%s would make the etcd cluster %s of its word, and the operator reckons %s, so the pod is not told to go: run both images of one release", r.pod(i), page.Tried.Cluster, r.reckoned(page.Word))
	case start != nil && word != nil && word.Again >= rewrites && !r.shown(i):
		return r.unheard(i)
	case start != nil:
		return r.pod(i) + " begins a new etcd cluster"
	case formed != nil:
		return lost(r.claim(i), formed.Cluster)
	case r.records.Born != nil:
		return lost(r.claim(i), *r.records.Born)
	default:
		return fmt.Sprintf("%s holds no data, and %s, made beside a claim, begins no etcd cluster: put the data back, or, to begin empty, pause the ControlPlane until its StatefulSet and claims are deleted", r.claim(i), set)
	}
}

// silent is the member that the quorum misses first: of those on record one that does not answer before one that does.
// Without a record they are those whose claims have held data, and where none has, those with a claim.
func (r *reading) silent() int {
	votes := r.which(r.heldData)
	if r.records.Formed != nil {
		votes = r.which(func(i int) bool { return r.onRecord(i) && r.joins(i) == nil })
	} else if len(votes) == 0 && r.records.Seeding == nil {
		votes = r.which(func(i int) bool { return r.members[i].claim != nil })
	}
	if i := slices.IndexFunc(votes, func(i int) bool { return r.members[i].answer == nil }); i >= 0 {
		return votes[i]
	}
	if len(votes) > 0 {
		return votes[0]
	}
	return 0
}

// strange is of a cluster that answers and is not on record.
func (r *reading) strange() string {
	cluster, formed := r.quorum.cluster, r.records.Formed
	i := slices.IndexFunc(r.members[:], func(m member) bool { return m.answer != nil && m.answer.Cluster == cluster })
	expected := formed == nil && r.madeBy(r.records.Seeding, cluster) != ""
	switch {
	case formed != nil:
		return fmt.Sprintf("%s serves the etcd cluster %s, and the one on record is %s: put the data of that one back on %s", r.pod(i), cluster, formed.Cluster, r.claim(i))
	case expected && r.unnoted(i):
		return r.notNoted(i)
	case expected && r.members[i].page == nil:
		return fmt.Sprintf("%s begins a new etcd cluster, which goes on record once its page answers: %s", r.pod(i), why(r.members[i].unpaged))
	case expected:
		return r.pod(i) + " begins a new etcd cluster"
	}
	return fmt.Sprintf("%s serves the etcd cluster %s, which the start on record does not make: look where the data on %s comes from, and to go on with it delete StatefulSet %s alone", r.pod(i), cluster, r.claim(i), r.set.Name)
}

func lost(claim string, cluster etcdpage.ID) string {
	return fmt.Sprintf("%s holds no data of the etcd cluster %s, and Lodia begins no empty one in its place: a person has to put the data back", claim, cluster)
}
