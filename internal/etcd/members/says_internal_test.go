// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"context"
	"errors"
	"slices"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"

	"go.lodia.io/lodia/internal/etcdpage"
)

func container(change func(*corev1.ContainerStatus)) func(*reading) {
	return func(r *reading) {
		c := corev1.ContainerStatus{Name: "etcd"}
		change(&c)
		r.pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "another"}, c}
	}
}

func ended(code int32, reason, message string) *corev1.ContainerStateTerminated {
	return &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason, Message: message}
}

func TestAMemberThatDoesNotServeSaysWhy(t *testing.T) {
	says := func(change func(*etcdpage.Page)) func(*reading) {
		return func(r *reading) {
			page("", "")(r)
			change(r.page)
		}
	}
	now := func(end *corev1.ContainerStateTerminated) func(*reading) {
		return container(func(c *corev1.ContainerStatus) { c.State.Terminated = end })
	}
	before := func(end *corev1.ContainerStateTerminated, state corev1.ContainerState) func(*reading) {
		return container(func(c *corev1.ContainerStatus) { c.State, c.LastTerminationState.Terminated = state, end })
	}
	unread := func(err error) func(*reading) { return func(r *reading) { r.answer.NotRead = err } }
	for _, c := range []struct {
		name string
		read *reading
		want string
	}{
		{"no pod", empty(), ""},
		{"no read through the quorum by its own time", member(answers(other), unread(context.DeadlineExceeded)), "its etcd reads nothing through the quorum: timed out"},
		{"no read through the quorum by etcd's time", member(answers(other), unread(rpctypes.ErrTimeout)), "its etcd reads nothing through the quorum: timed out"},
		{"no read through the quorum in etcd's words", member(answers(other), unread(status.Error(codes.DataLoss, "etcdserver: corrupt cluster"))), "its etcd reads nothing through the quorum: etcdserver: corrupt cluster"},
		{"etcd runs and refuses", member(page(etcdpage.StateRuns, "")), "its etcd does not answer: connection refused"},
		{"its page names a failure", member(says(func(p *etcdpage.Page) { p.Failed, p.Waits = "the volume is\nof another", "a person" })), "the volume is of another"},
		{"its page names a wait", member(says(func(p *etcdpage.Page) { p.Waits = "a word" })), "it waits for a word"},
		{"its page names nothing", member(says(func(*etcdpage.Page) {})), ""},
		{"no page", member(), "its page does not answer: connection refused"},
		{"its etcd has ended with a code", member(now(ended(2, "Error", `{"pod":"pod-1","state":"Runs","understands":1,"ended":{"who":"etcd","code":2}}`))), "its etcd ended with the code 2"},
		{"a signal has ended its etcd", member(now(ended(137, "Error", `{"pod":"pod-1","state":"Runs","understands":1,"ended":{"who":"etcd","signal":9}}`))), "the signal 9 ended its etcd"},
		{"its helper has ended", member(now(ended(1, "Error", `{"pod":"pod-1","state":"","understands":1,"ended":{"who":"helper","reason":"listen: address in use"}}`))), "its helper ended: listen: address in use"},
		{"its container has ended without a word", member(now(ended(137, "OOMKilled", ""))), "its container ended with the code 137: OOMKilled"},
		{"its container waits to start again", member(before(ended(2, "Error", ""), corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}})), "its container ended with the code 2: Error"},
		{"its container has started again", member(before(ended(2, "Error", ""), corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})), "its page does not answer: connection refused; before that its container ended with the code 2: Error"},
	} {
		if got := unserved(c.read); got != c.want {
			t.Errorf("%s: it says %q, want %q", c.name, got, c.want)
		}
	}
}

func TestAnEtcdThatAnswersForItselfAloneDoesNotServeAndItsAlarmsAreTold(t *testing.T) {
	r := member(formed, answers(other), forItselfAlone)
	r.answer.Alarms = []string{"CORRUPT", "NOSPACE"}
	said := say(r, r.records)
	if said.Members[0].Serves || !slices.Equal(said.Alarms, r.answer.Alarms) {
		t.Errorf("it says %+v, of an etcd that answers %+v", said, r.answer)
	}
}

func TestWhatIsWaitedForNamesTheObjectAndWhatAPersonDoes(t *testing.T) {
	const marked = "PersistentVolumeClaim data-dev-etcd-0 is marked for deletion, and its data goes with Pod dev-etcd-0: save the data before the pod ends"
	unlisted := func(r *reading) { r.answer.NotListed = errors.New("timed out") }
	for _, c := range []struct {
		name string
		read *reading
		want string
	}{
		{"the claim of a member that serves ends", member(formed, answers(other), claimEnds), marked},
		{"the claim of a member that answers for itself alone ends", member(formed, answers(other), forItselfAlone, claimEnds), marked},
		{"the claim of a pod of an older template ends", member(formed, answers(other), older, claimEnds), marked},
		{"the cluster on record answers", member(formed, answers(other)), ""},
		{"the cluster on record answers, and its note is not written yet", member(formed, answers(other), unnamed), ""},
		{"the cluster on record answers, and its note cannot be written", member(formed, answers(other), unnoted), "Pod dev-etcd-0 is not ready until its helper has written its note: no space left on device"},
		{"the cluster on record answers beside a word that does not hold", member(formed, answers(other), func(r *reading) { r.page.Failed = "the volume holds data" }), ""},
		{"another cluster than the one on record answers, and its note cannot be written", member(formed, answers(makes(first)), unnoted), "Pod dev-etcd-0 serves the etcd cluster " + makes(first).String() + ", and the one on record is 00000000000000a5: put the data of that one back on PersistentVolumeClaim data-dev-etcd-0"},
		{"the cluster of the start answers, and its note is not written yet", member(start("this pod", first), answers(makes(first)), unnamed), "Pod dev-etcd-0 begins a new etcd cluster"},
		{"the cluster of the start answers, and its note cannot be written", member(start("this pod", first), answers(makes(first)), unnoted), "Pod dev-etcd-0 is not ready until its helper has written its note: no space left on device"},
		{"the cluster of the start answers, and its page does not", member(start("this pod", first), answers(makes(first)), noPage), "Pod dev-etcd-0 begins a new etcd cluster, which goes on record once its page answers: connection refused"},
		{"it lists no members", member(noBirth, answers(other), unlisted), "the etcd cluster 00000000000000a5 goes on record once Pod dev-etcd-0 lists its members: timed out"},
		{"no word of the start makes it", member(start("this pod", first), answers(other)), "Pod dev-etcd-0 serves the etcd cluster 00000000000000a5, which the start on record does not make: look where the data on PersistentVolumeClaim data-dev-etcd-0 comes from, and to go on with it delete StatefulSet dev-etcd alone"},
		{"it answers for itself alone", member(formed, answers(other), forItselfAlone), "the etcd in Pod dev-etcd-0 answers, and reads nothing through its quorum: delete the pod if it stays so"},
		{"nobody answers", member(formed), "Pod dev-etcd-0 does not answer"},
		{"etcd starts", member(formed, page(etcdpage.StateRuns, "")), "the etcd in Pod dev-etcd-0 runs, and does not answer yet"},
		{"the page says nothing yet", member(formed, page("", "")), "Pod dev-etcd-0 has not looked at its volume yet"},
		{"the volume is another's", member(formed, page(etcdpage.StateForeign, "")), "Pod dev-etcd-0 starts no etcd on PersistentVolumeClaim data-dev-etcd-0, and says Foreign: a person has to look at the volume"},
		{"the data is of no cluster of the start", member(start("", first), startsNothing(first, other)), "Pod dev-etcd-0 starts no etcd on PersistentVolumeClaim data-dev-etcd-0, and says Failed: a person has to look at the volume"},
		{"the data is of another word of the start", member(start("", first, second), startsNothing(first, makes(second)), word(etcdpage.Word{ID: first})), "Pod dev-etcd-0 begins a new etcd cluster"},
		{"a state of a newer helper", member(formed, page("Mended", "")), `Pod dev-etcd-0 says "Mended", which this version of the operator does not know: its helper is newer, and a newer operator is awaited`},
		{"a birth", member(start("", first), page(etcdpage.StateNoData, "")), "Pod dev-etcd-0 begins a new etcd cluster"},
		{"the data of the cluster on record is gone", member(formed, page(etcdpage.StateNoData, "")), "PersistentVolumeClaim data-dev-etcd-0 holds no data of the etcd cluster 00000000000000a5, and Lodia begins no empty one in its place: a person has to put the data back"},
		{"the data of a tenant without a birth is gone", member(noBirth, page(etcdpage.StateNoData, "")), "PersistentVolumeClaim data-dev-etcd-0 holds no data, and StatefulSet dev-etcd was created while the claim was there, so no etcd cluster begins: put the data back, or, to begin empty, pause the ControlPlane, delete the StatefulSet and its claims, and end the pause once the claims are gone"},
	} {
		if got := waits(c.read, c.read.records); got != c.want {
			t.Errorf("%s: it waits for %q, want %q", c.name, got, c.want)
		}
	}
}
