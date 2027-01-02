// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
)

type served struct {
	t  *testing.T
	c  client.Client
	cp *lodiav1alpha1.ControlPlane
}

func servedBy(t *testing.T, members int) *served {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "dev-uid"}}
	if members == 3 {
		cp.Spec.HighAvailability.FailureTolerance = "Node"
	}
	s := &served{t: t, c: fake.NewClientBuilder().Build(), cp: cp}
	class := &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: "fast"}, Spec: lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi")}}}
	if _, err := etcdtest.Apply(t.Context(), s.c, etcd.Inputs{ControlPlane: cp, Class: class, Generation: 7}); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s *served) serve(options ...etcdtest.Option) {
	s.t.Helper()
	if err := etcdtest.Serve(s.t.Context(), s.c, s.cp.Namespace, s.cp.Name, options...); err != nil {
		s.t.Fatal(err)
	}
}

func (s *served) read() (*etcdSet, []corev1.Pod) {
	s.t.Helper()
	own, err := ownEtcd(s.t.Context(), s.c, s.cp)
	if err != nil || own == nil {
		s.t.Fatalf("the etcd is %v, %v", own, err)
	}
	set, err := etcdSetOf(own)
	if err != nil {
		s.t.Fatal(err)
	}
	pods, err := etcdPods(s.t.Context(), s.c, s.cp)
	if err != nil {
		s.t.Fatal(err)
	}
	return set, pods
}

func TestDatastoreReadySaysWhatIsOnRecordOfTheEtcd(t *testing.T) {
	const (
		full   = "0/3 nodes are available: 3 Insufficient memory."
		marked = "PersistentVolumeClaim data-dev-etcd-0 is marked for deletion, and its data goes with Pod dev-etcd-0: save the data before the pod ends"
		image  = "Back-off pulling image \"registry.example/etcd:v1\""
	)
	type options = []etcdtest.Option
	for _, c := range []struct {
		name            string
		members         int
		formed, unheard bool
		options         options
		change          func(*etcdSet, *[]corev1.Pod)
		missing         []string
		reason          string
		want            string
	}{
		{name: "of an etcd that its members' controller has not seen yet", members: 1, unheard: true, reason: lodiav1alpha1.ReasonProvisioning,
			want: "StatefulSet dev-etcd has 0 of 1 members serving; StatefulSet dev-etcd has 0 of 1 pods: see its events"},
		{name: "of a first member without a node", members: 1, options: options{etcdtest.Unscheduled(0, full)}, reason: lodiav1alpha1.ReasonProvisioning,
			want: "StatefulSet dev-etcd has 0 of 1 members serving; Pod dev-etcd-0 does not answer; pod dev-etcd-0 is not scheduled: " + full},
		{name: "of a first member whose image does not come", members: 1, options: options{etcdtest.Waiting(0, "ImagePullBackOff", image)}, reason: lodiav1alpha1.ReasonProvisioning,
			want: "StatefulSet dev-etcd has 0 of 1 members serving; Pod dev-etcd-0 does not answer; pod dev-etcd-0 waits: ImagePullBackOff: " + image},
		{name: "of a first member that does not answer", members: 1, options: options{etcdtest.Down(0)}, reason: lodiav1alpha1.ReasonProvisioning,
			want: "StatefulSet dev-etcd has 0 of 1 members serving; the etcd in Pod dev-etcd-0 runs, and does not answer yet; Pod dev-etcd-0: its etcd does not answer: timed out"},
		{name: "of one that serves", members: 1, formed: true, reason: lodiav1alpha1.ReasonReady,
			want: "StatefulSet dev-etcd has quorum, 1 of 1 members serving"},
		{name: "of one that serves on a claim that is going", members: 1, formed: true, options: options{etcdtest.Waits(marked)}, reason: lodiav1alpha1.ReasonReady,
			want: "StatefulSet dev-etcd has quorum, 1 of 1 members serving; " + marked},
		{name: "of a full one", members: 1, formed: true, options: options{etcdtest.Full()}, reason: lodiav1alpha1.ReasonSpaceExceeded,
			want: "StatefulSet dev-etcd is at its quota of 4Gi and takes only reads and deletes: Lodia frees what is no longer in use; if this stays, make room or raise the quota: https://docs.lodia.io/runbooks/etcd-full/"},
		{name: "of a full one that does not serve", members: 1, formed: true, options: options{etcdtest.Full(), etcdtest.QuorumLost()}, reason: lodiav1alpha1.ReasonQuorumLost,
			want: "StatefulSet dev-etcd has 0 of 1 members serving; the etcd in Pod dev-etcd-0 answers, and reads nothing through its quorum: delete the pod if it stays so; Pod dev-etcd-0: its etcd reads nothing through the quorum: timed out"},
		{name: "of one that went down", members: 1, formed: true, options: options{etcdtest.Down(0)}, reason: lodiav1alpha1.ReasonQuorumLost,
			want: "StatefulSet dev-etcd has 0 of 1 members serving; the etcd in Pod dev-etcd-0 runs, and does not answer yet; Pod dev-etcd-0: its etcd does not answer: timed out"},
		{name: "of one whose pod moves to a node that does not come", members: 1, formed: true, options: options{etcdtest.Unscheduled(0, full)}, reason: lodiav1alpha1.ReasonQuorumLost,
			want: "StatefulSet dev-etcd has 0 of 1 members serving; Pod dev-etcd-0 does not answer; pod dev-etcd-0 is not scheduled: " + full},
		{name: "of one that misses Secrets", members: 1, formed: true, missing: []string{"dev-etcd-peer-7", "dev-etcd-server-7"}, reason: lodiav1alpha1.ReasonProvisioning,
			want: "Secrets StatefulSet dev-etcd mounts do not exist: dev-etcd-peer-7, dev-etcd-server-7"},
		{name: "of one that is being deleted", members: 1, formed: true, change: func(set *etcdSet, _ *[]corev1.Pod) { set.DeletionTimestamp = new(metav1.Now()) }, reason: lodiav1alpha1.ReasonProvisioning,
			want: "StatefulSet dev-etcd is being deleted"},

		{name: "of three without a node", members: 3, options: options{etcdtest.Unscheduled(0, full), etcdtest.Unscheduled(1, full), etcdtest.Unscheduled(2, full)}, reason: lodiav1alpha1.ReasonProvisioning,
			want: "StatefulSet dev-etcd has 0 of 3 members serving; Pod dev-etcd-0 does not answer; pod dev-etcd-0 is not scheduled: " + full},
		{name: "of three that serve", members: 3, formed: true, reason: lodiav1alpha1.ReasonReady,
			want: "StatefulSet dev-etcd has quorum, 3 of 3 members serving"},
		{name: "of three of which one is down", members: 3, formed: true, options: options{etcdtest.Down(1)}, reason: lodiav1alpha1.ReasonReady,
			want: "StatefulSet dev-etcd has quorum, 2 of 3 members serving"},
		{name: "of the first of three, which the others have not joined", members: 3, options: options{etcdtest.Unscheduled(1, full), etcdtest.Waiting(2, "ImagePullBackOff", image)}, reason: lodiav1alpha1.ReasonReady,
			want: "StatefulSet dev-etcd has quorum, 1 of 3 members serving; pod dev-etcd-1 is not scheduled: " + full},
		{name: "of three of which the API server refuses one pod", members: 3, formed: true, options: options{etcdtest.Down(2)}, change: func(_ *etcdSet, pods *[]corev1.Pod) { *pods = (*pods)[:2] }, reason: lodiav1alpha1.ReasonReady,
			want: "StatefulSet dev-etcd has quorum, 2 of 3 members serving; StatefulSet dev-etcd has 2 of 3 pods: see its events"},
		{name: "of three of which one pod is on its way out", members: 3, formed: true, options: options{etcdtest.Unscheduled(0, full)}, change: func(_ *etcdSet, pods *[]corev1.Pod) { (*pods)[0].DeletionTimestamp = new(metav1.Now()) }, reason: lodiav1alpha1.ReasonReady,
			want: "StatefulSet dev-etcd has quorum, 2 of 3 members serving"},
		{name: "of three that are full", members: 3, formed: true, options: options{etcdtest.Full(), etcdtest.Down(2)}, reason: lodiav1alpha1.ReasonSpaceExceeded,
			want: "StatefulSet dev-etcd is at its quota of 4Gi and takes only reads and deletes: Lodia frees what is no longer in use; if this stays, make room or raise the quota: https://docs.lodia.io/runbooks/etcd-full/"},
		{name: "of three of which two are away", members: 3, formed: true, options: options{etcdtest.Down(1), etcdtest.Unscheduled(2, full)}, reason: lodiav1alpha1.ReasonQuorumLost,
			want: "StatefulSet dev-etcd has 0 of 3 members serving; the etcd in Pod dev-etcd-0 answers, and reads nothing through its quorum: delete the pod if it stays so; Pod dev-etcd-0: its etcd reads nothing through the quorum: timed out; Pod dev-etcd-1: its etcd does not answer: timed out; pod dev-etcd-2 is not scheduled: 0/3 nodes are available: 3 Insufficient memory."},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := servedBy(t, c.members)
			if c.formed {
				s.serve()
			}
			if !c.unheard {
				s.serve(c.options...)
			}
			set, pods := s.read()
			if c.change != nil {
				c.change(set, &pods)
			}
			got := set.readiness(c.missing, unstartedOf(set.StatefulSet, pods))
			if got.Status == metav1.ConditionTrue != (c.reason == lodiav1alpha1.ReasonReady) || got.Reason != c.reason || got.Message != c.want {
				t.Errorf("DatastoreReady is %s %s\n%q, want %s\n%q", got.Status, got.Reason, got.Message, c.reason, c.want)
			}
		})
	}
}

func TestTheCertificatesOfAnEtcdAreInPlaceOnceEveryWantedMemberServesInAPodOfTheNewestTemplate(t *testing.T) {
	inPlace := contract.EtcdMembers{Generation: 7, Ready: true}
	for _, c := range []struct {
		name    string
		members int
		options []etcdtest.Option
		change  func(*etcdSet)
		want    contract.EtcdMembers
	}{
		{name: "one that serves", members: 1, want: inPlace},
		{name: "one that is down", members: 1, options: []etcdtest.Option{etcdtest.Down(0)}, want: contract.EtcdMembers{Generation: 7}},
		{name: "a status behind the template", members: 1, change: func(set *etcdSet) { set.Generation++ }, want: contract.EtcdMembers{Generation: 7}},
		{name: "a pod of the template before", members: 1, change: func(set *etcdSet) { set.Status.UpdateRevision = "newer" }, want: contract.EtcdMembers{Generation: 7}},
		{name: "a status without a revision", members: 1, change: func(set *etcdSet) {
			set.Status.UpdateRevision, set.records.Says.Members[0].Revision = "", ""
		}, want: contract.EtcdMembers{Generation: 7}},
		{name: "one that does not vote", members: 1, change: func(set *etcdSet) { set.records.Says.Members[0].Votes = false }, want: contract.EtcdMembers{Generation: 7}},
		{name: "no word of its members yet", members: 1, change: func(set *etcdSet) { set.records.Says = nil }, want: contract.EtcdMembers{Generation: 7}},
		{name: "three that serve", members: 3, want: inPlace},
		{name: "three of which the last is down", members: 3, options: []etcdtest.Option{etcdtest.Down(2)}, want: contract.EtcdMembers{Generation: 7}},
		{name: "two of three", members: 3, change: func(set *etcdSet) { set.records.Says.Members = set.records.Says.Members[:2] }, want: contract.EtcdMembers{Generation: 7}},
		{name: "one wanted, and a second that leaves", members: 3, options: []etcdtest.Option{etcdtest.Down(2)}, change: func(set *etcdSet) { set.wanted = 1 }, want: inPlace},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := servedBy(t, c.members)
			s.serve()
			s.serve(c.options...)
			set, _ := s.read()
			if c.change != nil {
				c.change(set)
			}
			if got := (&Look{etcd: set}).Members(s.cp); got != c.want {
				t.Errorf("the certificates of %s are %+v, want %+v", c.name, got, c.want)
			}
		})
	}
	if got := (&Look{}).Members(&lodiav1alpha1.ControlPlane{}); got != (contract.EtcdMembers{}) {
		t.Errorf("the certificates of a tenant without an etcd are %+v, want none", got)
	}
}

func TestARecordThatNobodyCanReadIsNotTakenForNone(t *testing.T) {
	s := servedBy(t, 1)
	s.serve()
	for _, key := range []string{lodiav1alpha1.EtcdBirthAnnotation, lodiav1alpha1.EtcdMembersAnnotation, lodiav1alpha1.EtcdFormedAnnotation, lodiav1alpha1.EtcdSaysAnnotation} {
		own, err := ownEtcd(t.Context(), s.c, s.cp)
		if err != nil {
			t.Fatal(err)
		}
		own.Annotations[key] = "{no JSON"
		if set, err := etcdSetOf(own); set != nil || err == nil || !strings.Contains(err.Error(), key) || !strings.Contains(err.Error(), "dev-etcd") {
			t.Errorf("with %s that is no JSON the etcd is %v, and the error %v, want none and both named", key, set, err)
		}
	}
}

func TestThePodsOfAnEtcdSayItsMemoryAndWhetherItRanOutSince(t *testing.T) {
	since := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	ended := func(code int32, reason string, after time.Duration) corev1.ContainerState {
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason, FinishedAt: metav1.NewTime(since.Add(after))}}
	}
	runs := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	for name, row := range map[string]struct {
		limits []string
		status corev1.ContainerStatus
		limit  string
		killed bool
	}{
		"the least of three":             {limits: []string{"8Gi", "4Gi", "6Gi"}, limit: "4Gi"},
		"two without a limit":            {limits: []string{"0", "4Gi", "0"}, limit: "4Gi"},
		"none with one":                  {limits: []string{"0", "0"}, limit: "0"},
		"killed, and not started again":  {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: ended(137, "OOMKilled", time.Second)}, limit: "4Gi", killed: true},
		"killed, and running again":      {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(137, "OOMKilled", 0)}, limit: "4Gi", killed: true},
		"killed before":                  {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(137, "OOMKilled", -time.Second)}, limit: "4Gi"},
		"killed, and the cause missed":   {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(137, "Error", time.Second)}, limit: "4Gi", killed: true},
		"ended for another cause":        {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(2, "Error", time.Second)}, limit: "4Gi"},
		"another container killed in it": {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "copy", State: runs, LastTerminationState: ended(137, "OOMKilled", time.Second)}, limit: "4Gi"},
	} {
		t.Run(name, func(t *testing.T) {
			with := func(name, memory string) corev1.Container {
				return corev1.Container{Name: name, Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)}}}
			}
			var pods []corev1.Pod
			for _, limit := range row.limits {
				pods = append(pods, corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{with("copy", "1Gi"), with("etcd", limit)}}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{row.status}}})
			}
			limit, killed := etcdMemory(pods, since)
			if want := resource.MustParse(row.limit); limit != want.Value() || killed != row.killed {
				t.Errorf("the pods say a limit of %d bytes, and that memory killed one: %t, want %d and %t", limit, killed, want.Value(), row.killed)
			}
		})
	}
}
