// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"cmp"
	"context"
	"slices"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"

	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

func container(change func(*corev1.ContainerStatus)) state {
	return func(r *reading) {
		c := corev1.ContainerStatus{Name: "etcd"}
		change(&c)
		r.members[0].pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "another"}, c}
	}
}

func ended(code int32, reason, message string) *corev1.ContainerStateTerminated {
	return &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason, Message: message}
}

func TestAMemberThatDoesNotServeSaysWhy(t *testing.T) {
	tells := func(change func(*etcdpage.Page)) state {
		return func(r *reading) {
			page(0, "")(r)
			change(r.members[0].page)
		}
	}
	is := func(end *corev1.ContainerStateTerminated) state {
		return container(func(c *corev1.ContainerStatus) { c.State.Terminated = end })
	}
	was := func(end *corev1.ContainerStateTerminated, state corev1.ContainerState) state {
		return container(func(c *corev1.ContainerStatus) { c.State, c.LastTerminationState.Terminated = state, end })
	}
	unread := func(err error) state { return func(r *reading) { r.members[0].answer.NotRead = err } }
	for _, c := range []struct {
		name string
		read *reading
		of   int
		want string
	}{
		{"no pod", empty(), 0, ""},
		{"no read through the quorum by its own time", one(answers(other), unread(context.DeadlineExceeded)), 0, "its etcd reads nothing through the quorum: timed out"},
		{"no read through the quorum by etcd's time", one(answers(other), unread(rpctypes.ErrTimeout)), 0, "its etcd reads nothing through the quorum: timed out"},
		{"no read through the quorum in etcd's words", one(answers(other), unread(status.Error(codes.DataLoss, "etcdserver: corrupt cluster"))), 0, "its etcd reads nothing through the quorum: etcdserver: corrupt cluster"},
		{"no read through the quorum beside others that serve", three(answersAlone(1)), 1, "its etcd reads nothing through the quorum: timed out"},
		{"a learner", three(learning(1, 0)), 1, "its etcd is a learner, which votes once it holds all"},
		{"a member that was removed", three(lacks(1), runs(1, voter(1), nil), answersAlone(1)), 1, "its etcd runs the member 00000000000000b1, which the cluster has removed, and it ends by itself"},
		{"etcd runs and refuses", one(page(0, etcdpage.StateRuns)), 0, "its etcd does not answer: connection refused"},
		{"its page names a failure", one(tells(func(p *etcdpage.Page) { p.Failed, p.Waits = "the volume is\nof another", "a person" })), 0, "the volume is of another"},
		{"its page names a wait", one(tells(func(p *etcdpage.Page) { p.Waits = "a word" })), 0, "it waits for a word"},
		{"its page names nothing", one(tells(func(*etcdpage.Page) {})), 0, ""},
		{"no page", one(), 0, "its page does not answer: connection refused"},
		{"its Node is not Ready", three(silent(1), on(1, nodeUnready)), 1, "its Node node-b is not Ready"},
		{"its Node is gone", three(silent(1), on(1, nodeAbsent)), 1, "its Node node-b is gone"},
		{"its etcd has ended with a code", one(is(ended(2, "Error", `{"pod":"pod-1","state":"Runs","understands":1,"ended":{"who":"etcd","code":2}}`))), 0, "its etcd ended with the code 2"},
		{"a signal has ended its etcd", one(is(ended(137, "Error", `{"pod":"pod-1","state":"Runs","understands":1,"ended":{"who":"etcd","signal":9}}`))), 0, "the signal 9 ended its etcd"},
		{"its helper has ended", one(is(ended(1, "Error", `{"pod":"pod-1","state":"","understands":1,"ended":{"who":"helper","reason":"listen: address in use"}}`))), 0, "its helper ended: listen: address in use"},
		{"its container has ended without a word", one(is(ended(137, "OOMKilled", ""))), 0, "its container ended with the code 137: OOMKilled"},
		{"its container waits to start again", one(was(ended(2, "Error", ""), corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}})), 0, "its container ended with the code 2: Error"},
		{"its container has started again", one(was(ended(2, "Error", ""), corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})), 0, "its page does not answer: connection refused; before that its container ended with the code 2: Error"},
	} {
		if got := c.read.unserved(c.of, since(0).of(c.read), now); got != c.want {
			t.Errorf("%s: it says %q, want %q", c.name, got, c.want)
		}
	}
}

func TestAVoterThatAnswersOnlyItselfForFiveMinutesSaysWhatAPersonDoes(t *testing.T) {
	r := three(answersAlone(1))
	for ago, want := range map[time.Duration]string{
		5*time.Minute - 1: "its etcd reads nothing through the quorum: timed out",
		5 * time.Minute:   "its etcd reads nothing through the quorum that the others have: delete the pod",
	} {
		if got := r.unserved(1, since(ago).of(r), now); got != want {
			t.Errorf("after %s it says %q, want %q", ago, got, want)
		}
	}
}

func TestEachMemberOfInterestSaysHowItStands(t *testing.T) {
	summary := func(said *etcd.Says) (names, votes, serves []string) {
		for _, m := range said.Members {
			names = append(names, m.Name)
			if m.Votes {
				votes = append(votes, m.Name)
			}
			if m.Serves {
				serves = append(serves, m.Name)
			}
		}
		return names, votes, serves
	}
	none := all(noPod(1), noClaim(1), noPod(2), noClaim(2))
	for _, c := range []struct {
		name                 string
		read                 *reading
		names, votes, serves []string
	}{
		{"one is wanted", one(formed, answers(other)), []string{"dev-etcd-0"}, []string{"dev-etcd-0"}, []string{"dev-etcd-0"}},
		{"three are wanted, and one is there", three(lacks(1), lacks(2), none), []string{"dev-etcd-0", "dev-etcd-1", "dev-etcd-2"}, []string{"dev-etcd-0"}, []string{"dev-etcd-0"}},
		{"the pod of one that is not wanted is there", three(wantsOne, lacks(1), lacks(2), noPod(2)), []string{"dev-etcd-0", "dev-etcd-1"}, []string{"dev-etcd-0"}, []string{"dev-etcd-0"}},
		{"one that is not wanted is listed without a pod", three(wantsOne, noPod(1), lacks(2), noPod(2)), []string{"dev-etcd-0", "dev-etcd-1"}, []string{"dev-etcd-0"}, []string{"dev-etcd-0"}},
		{"one is a learner", three(learning(1, 0)), []string{"dev-etcd-0", "dev-etcd-1", "dev-etcd-2"}, []string{"dev-etcd-0", "dev-etcd-2"}, []string{"dev-etcd-0", "dev-etcd-2"}},
		{"one answers only itself", three(answersAlone(1)), []string{"dev-etcd-0", "dev-etcd-1", "dev-etcd-2"}, []string{"dev-etcd-0", "dev-etcd-1", "dev-etcd-2"}, []string{"dev-etcd-0", "dev-etcd-2"}},
		{"one runs a member that was removed", three(lacks(1), runs(1, voter(1), nil), answersAlone(1)), []string{"dev-etcd-0", "dev-etcd-1", "dev-etcd-2"}, []string{"dev-etcd-0", "dev-etcd-2"}, []string{"dev-etcd-0", "dev-etcd-2"}},
	} {
		names, votes, serves := summary(say(c.read, memory{}, now, c.read.records, ""))
		if !slices.Equal(names, c.names) || !slices.Equal(votes, c.votes) || !slices.Equal(serves, c.serves) {
			t.Errorf("%s: of %q %q vote and %q serve, want %q, %q and %q", c.name, names, votes, serves, c.names, c.votes, c.serves)
		}
	}
}

func TestEachTypeOfAnAlarmIsToldOnce(t *testing.T) {
	r := three(armed(voter(1)))
	r.members[2].answer.Alarms = append(r.members[2].answer.Alarms, etcd.Alarm{Member: voter(2), Type: "CORRUPT"})
	if said := say(r, memory{}, now, r.records, ""); !slices.Equal(said.Alarms, []string{"CORRUPT", "NOSPACE"}) {
		t.Errorf("it says %q", said.Alarms)
	}
}

func TestWhatIsWaitedForNamesTheObjectAndWhatAPersonDoes(t *testing.T) {
	const (
		ends0 = "PersistentVolumeClaim data-dev-etcd-0 is marked for deletion, and its data goes with Pod dev-etcd-0: save the data before the pod ends"
		gone0 = "PersistentVolumeClaim data-dev-etcd-0 is gone, and its data goes with Pod dev-etcd-0: save the data before the pod ends"
		joins = "Pod dev-etcd-2 joins the etcd cluster"
	)
	halves := func(r *reading) {
		r.members[1].answer.Connected = []etcdpage.ID{voter(0)}
		r.members[2].answer.Connected = []etcdpage.ID{voter(0)}
	}
	for _, c := range []struct {
		name string
		read *reading
		ago  time.Duration
		want string
	}{
		{"nothing", three(), time.Hour, ""},
		{"two voters are apart for two minutes", three(halves, older(1)), 2 * time.Minute, "the etcds of Pod dev-etcd-1 and Pod dev-etcd-2 have held no connection to each other for 2m: look at the network between Node node-b and Node node-c"},
		{"two voters are apart for less", three(halves), 2*time.Minute - 1, ""},
		{"two voters refuse a newcomer for two minutes", three(joining(2)), 2 * time.Minute, "the etcds of Pod dev-etcd-0 and Pod dev-etcd-1 have refused a new member as unhealthy for 2m: delete one of the two pods"},
		{"two voters refuse a newcomer for less", three(joining(2)), 2*time.Minute - 1, joins},
		{"a member without a pod joins", three(joining(2), noPod(2)), 0, "StatefulSet dev-etcd has no Pod dev-etcd-2 yet"},
		{"the volume of a member that joins cannot be written", three(joining(2), stopped(2, etcdpage.StateUnwritable), claimIs(2, time.Minute)), 0, "PersistentVolumeClaim data-dev-etcd-2 cannot be written, and Lodia deletes it once it is 10m old"},
		{"a learner does not hold all", three(learning(2, 0), marked(2)), 0, joins},
		{"a learner holds all on a Node that cannot be read", three(learning(2, revision), marked(2), on(2, nodeUnknown)), 0, "Pod dev-etcd-2 holds all that the etcd cluster has, and gets no vote, since its Node node-c cannot be read"},
		{"a learner does not see its word", three(added(2, 0), carries(2, etcdpage.Word{ID: word1, From: etcdpage.FromCluster, Source: learner(2).String(), Again: 5})), 0, "Pod dev-etcd-2 does not see its annotation lodia.io/etcd-start: look at the kubelet of Node node-c, or delete the pod"},
		{"the claim of a removed member is still there", three(lacks(1), noPod(1), claimGoing(1), lacks(2), noPod(2), noClaim(2), replicas(1)), 0, "Pod dev-etcd-1 joins the etcd cluster once PersistentVolumeClaim data-dev-etcd-1 of a former member is gone"},
		{"a member waits for a voter on record", three(lacks(1), silent(2)), 0, "Pod dev-etcd-1 joins the etcd cluster"},
		{"a member that is not wanted stays beside one that does not serve", three(wantsOne, silent(0), leads(1)), 0, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once the others serve"},
		{"a member that is not wanted stays beside member 0 that is made anew", three(wantsOne, claimGoing(0)), 0, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolumeClaim is marked for deletion"},
		{"a member that is not wanted stays beside member 0 whose volume is gone", three(wantsOne, volumeIsGone(0)), 0, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume is gone"},
		{"a member that is not wanted stays beside member 0 whose volume is gone, and no Node takes it", three(wantsOne, volumeIsGone(0)), time.Hour, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume is gone, and no Node takes the pod with a new volume"},
		{"a member that is not wanted stays beside member 0 whose Node is not Ready, and no other takes it", three(wantsOne, unready(0), on(0, nodeUnready)), time.Hour, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its Node has not been Ready for 5m, and no Node takes the pod with a new volume"},
		{"a member that is not wanted stays beside member 0 whose volume is gone, and a Node takes it", three(wantsOne, volumeIsGone(0), spare(0)), time.Hour, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume is gone"},
		{"a member that is not wanted stays beside member 0 whose pod ends", three(wantsOne, ends(0)), 0, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: it is ending"},
		{"a member that is not wanted stays beside member 0 whose pod is not Ready", three(wantsOne, unready(0)), 0, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: it is not Ready"},
		{"a member that is not wanted stays beside member 0 whose helper cannot write its note", three(wantsOne, unready(0), unnoted), 0, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its helper cannot write its note: no space left on device"},
		{"a member that is not wanted stays beside member 0 whose claim is gone", three(wantsOne, noClaim(0)), 0, "PersistentVolumeClaim data-dev-etcd-0 is gone, and its data goes with Pod dev-etcd-0: delete the pod while the other members serve, and Lodia makes the member anew"},
		{"the claim of a former member stays beside member 0 whose pod is not Ready", three(wantsOne, replicas(1), lacks(1), noPod(1), lacks(2), noPod(2), noClaim(2), unready(0)), 0, "PersistentVolumeClaim data-dev-etcd-1 is not wanted, and is deleted once Pod dev-etcd-0 is healthy again: it is not Ready"},
		{"the claim of a former member stays beside member 0 whose volume is gone", three(wantsOne, replicas(1), lacks(1), noPod(1), lacks(2), noPod(2), noClaim(2), volumeIsGone(0)), 0, "Pod dev-etcd-0 runs the only member of the etcd cluster, and its PersistentVolume is gone: a person has to look at it"},
		{"a member with the last volume is to be made anew", three(silent(2), on(2, nodeUnready), spare(2), volumeIsGone(0), volumeIsGone(1)), time.Hour, "Pod dev-etcd-2 is to be made anew, since its Node has not been Ready for 5m, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume is gone, and no Node takes the pod with a new volume"},
		{"a member is to be made anew, and no volume can be read", three(silent(2), on(2, nodeUnready), spare(2), volumeIsUnread(0), volumeIsUnread(1)), time.Hour, "Pod dev-etcd-2 is to be made anew, since its Node has not been Ready for 5m, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume cannot be read"},
		{"a member is to be made anew, and the volumes of the others are marked for deletion", three(silent(2), on(2, nodeUnready), spare(2), volumeEnds(0), volumeEnds(1)), time.Hour, "Pod dev-etcd-2 is to be made anew, since its Node has not been Ready for 5m, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume is marked for deletion"},
		{"a member is to be made anew, and the others have no claim and no volume", three(silent(2), on(2, nodeUnready), spare(2), noClaim(0), volumeIsGone(1)), time.Hour, "PersistentVolumeClaim data-dev-etcd-0 is gone, and its data goes with Pod dev-etcd-0: delete the pod while the other members serve, and Lodia makes the member anew"},
		{"a member that is not wanted and does not serve has the last volume", three(wantsOne, silent(2), volumeIsGone(0), volumeIsGone(1)), time.Hour, "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume is gone, and no Node takes the pod with a new volume"},
		{"a learner lies beyond the last pod", three(added(2, 0), offTheRecord(2), replicas(2)), 0, "Pod dev-etcd-2 is listed by an add that was called off, and leaves the etcd cluster once the others serve"},
		{"a former member has an alarm", three(armed(learner(2))), 0, "the alarm NOSPACE of the member 00000000000000c2, which has left the etcd cluster, is to be disarmed"},
		{"a member with lost data stays beside one that does not serve", three(stopped(2, etcdpage.StateDataLost), silent(1)), 0, "Pod dev-etcd-2 is to be made anew, since its data is lost, and leaves the etcd cluster once the others serve"},
		{"an older pod waits for the others", three(older(1)), 0, "Pod dev-etcd-1 is of an older template, and is evicted once the others have served and been connected for 45s"},
		{"an older pod waits while another ends", three(older(1), ends(2)), time.Hour, "Pod dev-etcd-1 is of an older template, and is not evicted before Pod dev-etcd-2 has ended"},
		{"an older pod is on a Node that is not Ready", three(older(1), on(1, nodeUnready), spare(1)), 0, "Pod dev-etcd-1 is of an older template, and is not evicted while its Node node-b is not Ready"},
		{"an older pod is on a Node that is gone", three(older(1), on(1, nodeAbsent)), 0, "Pod dev-etcd-1 is of an older template, and is not evicted while its Node node-b is gone"},
		{"an older pod is on a Node that cannot be read", three(older(1), on(1, nodeUnknown)), time.Hour, "Pod dev-etcd-1 is of an older template, and is not evicted while its Node node-b cannot be read"},
		{"the claim of one of three voters is gone", three(older(0), noClaim(1)), time.Hour, "PersistentVolumeClaim data-dev-etcd-1 is gone, and its data goes with Pod dev-etcd-1: delete the pod while the other members serve, and Lodia makes the member anew"},
		{"the claim of one of two voters is gone", three(joining(2), noClaim(0)), time.Hour, "PersistentVolumeClaim data-dev-etcd-0 is gone, and its data goes with Pod dev-etcd-0: keep the pod until three members vote, when the member can be made anew, or save the data first"},
		{"the claim of one of three voters is gone, and nobody answers the operator", three(shutOut, older(0), noClaim(1)), time.Hour, "PersistentVolumeClaim data-dev-etcd-1 is gone, and its data goes with Pod dev-etcd-1: delete the pod while the other members serve, and Lodia makes the member anew"},
		{"the claim of a member that is to join is not known yet", three(joining(2), noClaim(2)), 0, joins},
		{"an older pod waits while the database is full", three(older(1), spaceExceeded), time.Minute, "Pod dev-etcd-1 is of an older template, and is not evicted while the etcd database has no space left"},
		{"an older pod gets a larger quota, and waits for the others", three(older(1), spaceExceeded, quotas("2000", "1000")), 0, "Pod dev-etcd-1 is of an older template, and is evicted once the others have served and been connected for 45s"},
		{"an eviction is refused for less than ten minutes", three(older(1)), 10*time.Minute - 1, "Pod dev-etcd-1 is of an older template, and is to be evicted"},
		{"an older pod waits for a voter whose metrics cannot be read", three(older(1), func(r *reading) { r.members[2].answer.Unmeasured = errRefused }), time.Hour, "Pod dev-etcd-1 is of an older template, and is not evicted while the metrics of Pod dev-etcd-2 cannot be read: connection refused"},
		{"an eviction is refused for ten minutes", three(older(1)), 10 * time.Minute, "Pod dev-etcd-1 is of an older template, and its eviction has been refused for 10m: the budget"},
		{"an eviction is refused for ten minutes while nobody answers", three(shutOut, older(1)), 10 * time.Minute, "Pod dev-etcd-1 is of an older template, and its eviction has been refused for 10m: the budget"},
		{"nobody answers, and another than the older pod is not up", three(shutOut, older(1), isDown(0)), time.Hour, "Pod dev-etcd-0 does not answer"},
		{"the Node of a voter is not Ready", three(silent(2), on(2, nodeUnready), spare(2)), time.Hour, "Pod dev-etcd-2 is to be made anew, since its Node has not been Ready for 5m, and leaves the etcd cluster once the others serve"},
		{"no Node takes the pod of one that is not Ready", three(silent(2), on(2, nodeUnready)), time.Hour, "Pod dev-etcd-2 is to be made anew, since its Node has not been Ready for 5m, and waits for a Node that takes it with a new volume"},
		{"the Node of a pod is not Ready for less than five minutes", three(silent(2), on(2, nodeUnready)), 5*time.Minute - 1, ""},
		{"a pod has no Node, and the Nodes cannot be listed", three(unplaced(2, time.Hour), boundTo(2, "kubernetes.io/hostname", "node-x")), time.Hour, ""},
		{"no Node takes the pod whose volume is gone", three(silent(2), volumeIsGone(2)), time.Hour, "Pod dev-etcd-2 is to be made anew, since its PersistentVolume is gone, and waits for a Node that takes it with a new volume"},
		{"no Node takes the pod of one of two voters whose volume is gone", three(joining(2), volumeIsGone(0)), time.Hour, "Pod dev-etcd-0 is to be made anew, since its PersistentVolume is gone, and waits for a Node that takes it with a new volume"},
		{"the volume of an only voter that serves is gone for the first pass that sees it", one(formed, answers(other), volumeIsGone(0), spare(0)), 0, "Pod dev-etcd-0 runs the only member of the etcd cluster, and its PersistentVolume is gone: a person has to look at it"},
		{"the Node of an only voter that serves is not Ready", one(formed, answers(other), on(0, nodeUnready), spare(0)), time.Hour, "Pod dev-etcd-0 runs the only member of the etcd cluster, and its Node has not been Ready for 5m: a person has to look at it"},
		{"no Node takes the pod of an only voter that serves", one(formed, answers(other), on(0, nodeUnready)), time.Hour, "Pod dev-etcd-0 runs the only member of the etcd cluster, and its Node has not been Ready for 5m: a person has to look at it"},
		{"the volume of a voter cannot be read", three(stopped(2, etcdpage.StateUnreadable)), 0, "Pod dev-etcd-2 starts no etcd on PersistentVolumeClaim data-dev-etcd-2, and says Unreadable: a person has to look at the volume"},
		{"a list names a member at no pod", three(strayFirst), 0, "the etcd cluster 00000000000000a5 lists a member at https://elsewhere:2380, which is no pod of StatefulSet dev-etcd: remove that member from the cluster"},
		{"two clusters answer", three(noRecord, func(r *reading) { r.members[1].answer.Cluster = makes(word2) }), 0, "the pods of StatefulSet dev-etcd serve two etcd clusters, and none of them is on record: look where the data on their volumes comes from"},
		{"two of three do not answer", three(answersAlone(0), silent(1), silent(2)), 0, "Pod dev-etcd-1 does not answer"},
		{"the volume of a member with data cannot be written", one(formed, page(0, etcdpage.StateUnwritable)), time.Hour, "the volume of PersistentVolumeClaim data-dev-etcd-0 has held data, and shows nothing now and cannot be written: a person has to look at it"},
		{"the volume of the pod that was told to go cannot be written", one(start("this pod", word1), word(goes), shows(etcdpage.StateUnwritable, word1)), time.Hour, "the new etcd cluster can be on the volume of PersistentVolumeClaim data-dev-etcd-0, which shows nothing now and cannot be written: mend the volume, or delete the claim to begin another cluster"},
		{"a pod has tried the word of the start, and its claim is gone", one(start("", word1), shows(etcdpage.StateTried, word1), word(etcdpage.Word{ID: word1}), noClaim(0)), 0, "PersistentVolumeClaim data-dev-etcd-0 is gone, and no etcd cluster begins without it: delete Pod dev-etcd-0"},
		{"the volume of a birth cannot be written yet", one(start("", word1), page(0, etcdpage.StateUnwritable), claimIs(0, time.Minute)), 0, "PersistentVolumeClaim data-dev-etcd-0 cannot be written, and Lodia deletes it once it is 10m old"},

		{"the claim of a member that serves ends", one(formed, answers(other), marked(0), claimGoing(0)), 0, ends0},
		{"the claim of a member that serves is gone", one(formed, answers(other), noClaim(0)), time.Hour, gone0},
		{"the claim of a member that does not answer is gone", one(formed, noClaim(0)), time.Hour, gone0},
		{"the claim of a member that answers for itself alone ends", one(formed, answers(other), answersAlone(0), claimGoing(0)), 0, ends0},
		{"the claim of a pod of an older template ends", one(formed, answers(other), marked(0), older(0), claimGoing(0)), 0, ends0},
		{"the cluster on record answers", one(formed, answers(other), marked(0)), 0, ""},
		{"the cluster on record answers, and its note is not written yet", one(formed, answers(other), marked(0), unnamed), 0, ""},
		{"the cluster on record answers, and its note cannot be written", one(formed, answers(other), marked(0), unnoted), 0, "Pod dev-etcd-0 is not ready until its helper has written its note: no space left on device"},
		{"the cluster on record answers beside a word that does not hold", one(formed, answers(other), marked(0), func(r *reading) { r.members[0].page.Failed = "the volume holds data" }), 0, ""},
		{"another cluster than the one on record answers, and its note cannot be written", one(formed, answers(makes(word1)), unnoted), 0, "Pod dev-etcd-0 serves the etcd cluster " + makes(word1).String() + ", and the one on record is 00000000000000a5: put the data of that one back on PersistentVolumeClaim data-dev-etcd-0"},
		{"the cluster of the start answers, and its note is not written yet", one(start("this pod", word1), answers(makes(word1)), unnamed), 0, "Pod dev-etcd-0 begins a new etcd cluster"},
		{"the cluster of the start answers, and its note cannot be written", one(start("this pod", word1), answers(makes(word1)), unnoted), 0, "Pod dev-etcd-0 is not ready until its helper has written its note: no space left on device"},
		{"the cluster of the start answers, and its page does not", one(start("this pod", word1), answers(makes(word1)), noPage), 0, "Pod dev-etcd-0 begins a new etcd cluster, which goes on record once its page answers: connection refused"},
		{"no word of the start makes it", one(start("this pod", word1), answers(other)), 0, "Pod dev-etcd-0 serves the etcd cluster 00000000000000a5, which the start on record does not make: look where the data on PersistentVolumeClaim data-dev-etcd-0 comes from, and to go on with it delete StatefulSet dev-etcd alone"},
		{"it answers for itself alone", one(formed, answers(other), answersAlone(0)), 0, "the etcd in Pod dev-etcd-0 answers, and reads nothing through its quorum: delete the pod if it stays so"},
		{"nobody answers", one(formed), 0, "Pod dev-etcd-0 does not answer"},
		{"nobody answers in a pod of an older template whose Node cannot be read", one(formed, older(0), on(0, nodeUnknown)), time.Hour, "Pod dev-etcd-0 of an older template does not answer, and is not replaced while its Node node-a cannot be read"},
		{"etcd starts", one(formed, page(0, etcdpage.StateRuns)), 0, "the etcd in Pod dev-etcd-0 runs, and does not answer yet"},
		{"the page says nothing yet", one(formed, page(0, "")), 0, "Pod dev-etcd-0 has not looked at its volume yet"},
		{"the volume is another's", one(formed, page(0, etcdpage.StateForeign)), 0, "Pod dev-etcd-0 starts no etcd on PersistentVolumeClaim data-dev-etcd-0, and says Foreign: a person has to look at the volume"},
		{"the data is of no cluster of the start", one(start("", word1), startsNothing(word1, other)), 0, "Pod dev-etcd-0 starts no etcd on PersistentVolumeClaim data-dev-etcd-0, and says Failed: a person has to look at the volume"},
		{"the data is of another word of the start", one(start("", word1, word2), startsNothing(word1, makes(word2)), word(etcdpage.Word{ID: word1})), 0, "Pod dev-etcd-0 begins a new etcd cluster"},
		{"a state of a newer helper", one(formed, page(0, "Mended")), 0, `Pod dev-etcd-0 says "Mended", which this version of the operator does not know: its helper is newer, and a newer operator is awaited`},
		{"a birth", one(start("", word1), shows(etcdpage.StateNoData, "")), 0, "Pod dev-etcd-0 begins a new etcd cluster"},
		{"the data of the cluster on record is gone", one(formed, shows(etcdpage.StateNoData, "")), 0, "PersistentVolumeClaim data-dev-etcd-0 holds no data of the etcd cluster 00000000000000a5, and Lodia begins no empty one in its place: a person has to put the data back"},
		{"member 0 of a birth is empty beside claims that have held data", three(noRecord, silent(1), silent(2), stopped(0, etcdpage.StateNoData), unmarked(0), func(r *reading) { r.birth = &etcd.Birth{From: etcdpage.FromEmpty} }), time.Hour, "Pod dev-etcd-1 does not answer"},
		{"the data of a tenant without a birth is gone", one(noBirth, shows(etcdpage.StateNoData, "")), 0, "PersistentVolumeClaim data-dev-etcd-0 holds no data, and StatefulSet dev-etcd, made beside a claim, begins no etcd cluster: put the data back, or, to begin empty, pause the ControlPlane until its StatefulSet and claims are deleted"},
	} {
		m, waits := since(c.ago).of(c.read), ""
		for _, s := range choose(c.read, m, now) {
			waits = cmp.Or(waits, s.waits)
		}
		if got := say(c.read, m, now, c.read.records, waits).Waits; got != c.want {
			t.Errorf("%s: it waits for %q, want %q", c.name, got, c.want)
		}
	}
}
