// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/testenv"
)

var env *testenv.Env

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the tests of etcd's stand-in")
	env = testenv.Start(testenv.Options{})
	os.Exit(env.Finish(m.Run()))
}

type tenant struct {
	t  *testing.T
	c  client.WithWatch
	in etcd.Inputs
}

func newTenant(t *testing.T, members int32) *tenant {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "stand-in-"}}
	if err := env.Client.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return tenantIn(t, env.Client, ns.Name, members)
}

func tenantIn(t *testing.T, c client.WithWatch, ns string, members int32) *tenant {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns, UID: uuid.NewUUID()}}
	if members == 3 {
		cp.Spec.HighAvailability.FailureTolerance = "Node"
	}
	class := &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "fast", UID: uuid.NewUUID(), Generation: 1},
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi")}},
	}
	return &tenant{t: t, c: c, in: etcd.Inputs{ControlPlane: cp, Class: class, Generation: 1}}
}

func (n *tenant) apply() {
	n.t.Helper()
	if _, err := etcdtest.Apply(n.t.Context(), n.c, n.in); err != nil {
		n.t.Fatal(err)
	}
}

func (n *tenant) changesTheTemplate() {
	n.t.Helper()
	n.in.Generation++
	n.apply()
}

func (n *tenant) try(options ...etcdtest.Option) error {
	return etcdtest.Serve(n.t.Context(), n.c, n.in.ControlPlane.Namespace, "dev", options...)
}

func (n *tenant) serve(options ...etcdtest.Option) {
	n.t.Helper()
	if err := n.try(options...); err != nil {
		n.t.Fatal(err)
	}
}

func (n *tenant) set() *appsv1.StatefulSet {
	n.t.Helper()
	set := &appsv1.StatefulSet{}
	if err := n.c.Get(n.t.Context(), client.ObjectKey{Namespace: n.in.ControlPlane.Namespace, Name: "dev-etcd"}, set); err != nil {
		n.t.Fatal(err)
	}
	return set
}

func (n *tenant) records() etcd.Records {
	n.t.Helper()
	records, err := etcd.RecordsOf(n.set())
	if err != nil {
		n.t.Fatal(err)
	}
	return records
}

func (n *tenant) pods() []corev1.Pod {
	n.t.Helper()
	pods := &corev1.PodList{}
	if err := n.c.List(n.t.Context(), pods, client.InNamespace(n.in.ControlPlane.Namespace), client.MatchingLabels(etcd.PodLabels("dev"))); err != nil {
		n.t.Fatal(err)
	}
	return pods.Items
}

func (n *tenant) claims() []corev1.PersistentVolumeClaim {
	n.t.Helper()
	claims := &corev1.PersistentVolumeClaimList{}
	if err := n.c.List(n.t.Context(), claims, client.InNamespace(n.in.ControlPlane.Namespace)); err != nil {
		n.t.Fatal(err)
	}
	return claims.Items
}

type reading struct {
	Formed, Answers        bool
	Vote, Serve, Ready     int
	Updated                string
	Alarms, Unstarted, Say []string
	Waits                  string
}

func atRest(members int) reading {
	return reading{Formed: true, Answers: true, Vote: members, Serve: members, Ready: members, Updated: fmt.Sprintf("%d of %d", members, members)}
}

func (n *tenant) reads() reading {
	n.t.Helper()
	set, records := n.set(), n.records()
	if (records.Formed == nil) != (records.Born == nil) {
		n.t.Errorf("born is %v, and formed is %+v", records.Born, records.Formed)
	}
	said := reading{Formed: records.Formed != nil, Answers: records.Says.Cluster != nil, Ready: int(set.Status.ReadyReplicas), Updated: "unknown", Alarms: records.Says.Alarms, Waits: records.Says.Waits}
	if s := set.Status; s.ObservedGeneration == set.Generation {
		said.Updated = fmt.Sprintf("%d of %d", min(s.UpdatedReplicas, s.AvailableReplicas-(s.Replicas-s.UpdatedReplicas)), *set.Spec.Replicas)
	}
	byName, byAddress := map[string]*corev1.Pod{}, map[string]string{}
	for _, pod := range n.pods() {
		byName[pod.Name] = &pod
		if why := podstatus.Unstarted(&pod); why != "" {
			said.Unstarted = append(said.Unstarted, pod.Name+" "+why)
		}
		if revision := pod.Labels[appsv1.ControllerRevisionHashLabelKey]; revision != set.Status.UpdateRevision && revision != set.Status.CurrentRevision {
			n.t.Errorf("Pod %s is of the revision %s, and the StatefulSet has %s and %s", pod.Name, revision, set.Status.CurrentRevision, set.Status.UpdateRevision)
		}
		if podstatus.Ready(&pod) && (pod.Status.PodIP == "" || pod.Spec.NodeName == "" || pod.Status.Phase != corev1.PodRunning) {
			n.t.Errorf("Pod %s is ready in the phase %s on the node %q at the address %q", pod.Name, pod.Status.Phase, pod.Spec.NodeName, pod.Status.PodIP)
		}
		if waits := container(&pod).State.Running == nil && container(&pod).LastTerminationState.Terminated == nil; waits != (pod.Status.Phase == corev1.PodPending) {
			n.t.Errorf("Pod %s is in the phase %s with the container %+v", pod.Name, pod.Status.Phase, container(&pod))
		}
		if other := byAddress[pod.Status.PodIP]; other != "" && pod.Status.PodIP != "" {
			n.t.Errorf("Pods %s and %s have the one address %s", other, pod.Name, pod.Status.PodIP)
		}
		byAddress[pod.Status.PodIP] = pod.Name
	}
	for i, member := range records.Says.Members {
		pod := byName[member.Name]
		if want := contract.EtcdPodName("dev", i); member.Name != want || pod == nil || member.Pod != pod.UID || member.Revision != pod.Labels[appsv1.ControllerRevisionHashLabelKey] || member.Serves != podstatus.Ready(pod) {
			n.t.Errorf("etcd-says has %+v as member %d, whose pod is %+v", member, i, pod)
		} else if runs := container(pod).State.Running != nil; runs != (member.State != "") || member.Votes != (member.ID != nil) || runs && member.Serves != (member.Says == "") {
			n.t.Errorf("etcd-says has %+v of a pod whose container is %+v", member, container(pod))
		}
		if member.Votes {
			said.Vote++
		}
		if member.Serves {
			said.Serve++
		}
		if member.Says != "" {
			said.Say = append(said.Say, member.Name+" "+member.Says)
		}
	}
	return said
}

func container(pod *corev1.Pod) corev1.ContainerStatus {
	if len(pod.Status.ContainerStatuses) == 0 {
		return corev1.ContainerStatus{}
	}
	return pod.Status.ContainerStatuses[0]
}

func (n *tenant) expect(when string, want reading) {
	n.t.Helper()
	if diff := cmp.Diff(want, n.reads()); diff != "" {
		n.t.Errorf("%s it reads otherwise (-want +got):\n%s", when, diff)
	}
}

func TestAServedEtcdReadsAsFormedAndReady(t *testing.T) {
	t.Parallel()
	for _, members := range []int32{1, 3} {
		t.Run(fmt.Sprint(members), func(t *testing.T) {
			t.Parallel()
			n := newTenant(t, members)
			n.apply()
			n.serve()
			n.expect("served", atRest(int(members)))
			set, records := n.set(), n.records()
			wanted, err := etcd.WantedMembers(set)
			if err != nil || wanted != members || *set.Spec.Replicas != members {
				t.Errorf("%d members are wanted, and there are %d replicas: %v", wanted, *set.Spec.Replicas, err)
			}
			if generation, class := etcd.CertificateGeneration("dev", set), etcd.RecordedClass(set); generation != 1 || class.Name != "fast" {
				t.Errorf("the StatefulSet names the certificates %d and the class %+v", generation, class)
			}
			started := records.Says.Started
			if started == nil {
				t.Fatal("no start is on record")
			}
			made := etcdpage.Word{ID: started.Word}.Cluster(string(n.in.ControlPlane.UID), etcd.PeerURL(set.Namespace, "dev", "dev-etcd-0"))
			if f := records.Formed; f.Cluster != made || *records.Born != made || started.Cluster != made || *records.Says.Cluster != made || f.From != etcdpage.FromEmpty || f.Minor != "3.7" {
				t.Errorf("the word %s makes the cluster %s, and %s, %+v and %+v are on record", started.Word, made, records.Born, f, records.Says)
			}
			var voters []etcd.Voter
			for _, member := range records.Says.Members {
				if member.State != etcdpage.StateRuns || !member.Votes || slices.ContainsFunc(voters, func(v etcd.Voter) bool { return v.ID == *member.ID }) {
					t.Errorf("etcd-says has the member %+v", member)
				}
				voters = append(voters, etcd.Voter{Name: member.Name, ID: *member.ID})
			}
			if !slices.Equal(records.Formed.Voters, voters) {
				t.Errorf("the voters on record are %+v, and the members %+v", records.Formed.Voters, voters)
			}
		})
	}
}

func TestEachSituationReadsAsWhatItIsNamed(t *testing.T) {
	t.Parallel()
	const (
		full, image = "0/3 nodes are available: 3 Insufficient memory.", `Back-off pulling image "registry.example/etcd:test"`
		unread      = " its etcd reads nothing through the quorum: timed out"
		silent      = " its etcd does not answer: timed out"
		unreadWaits = "the etcd in Pod dev-etcd-0 answers, and reads nothing through its quorum: delete the pod if it stays so"
	)
	for name, c := range map[string]struct {
		members int32
		changed bool
		options []etcdtest.Option
		want    func(*reading)
	}{
		"a member that does not serve": {
			members: 3, options: []etcdtest.Option{etcdtest.Down(1)},
			want: func(r *reading) { r.Serve, r.Ready, r.Updated, r.Say = 2, 2, "2 of 3", []string{"dev-etcd-1" + silent} },
		},
		"a member that does not serve, in the words of a test": {
			members: 3, options: []etcdtest.Option{etcdtest.Down(1), etcdtest.Says(1, "its helper ended"), etcdtest.Waits("one member")},
			want: func(r *reading) {
				r.Serve, r.Ready, r.Updated, r.Say, r.Waits = 2, 2, "2 of 3", []string{"dev-etcd-1 its helper ended"}, "one member"
			},
		},
		"a lost quorum": {
			members: 3, options: []etcdtest.Option{etcdtest.QuorumLost()},
			want: func(r *reading) {
				r.Answers, r.Serve, r.Ready, r.Updated = false, 0, 0, "0 of 3"
				r.Say, r.Waits = []string{"dev-etcd-0" + unread, "dev-etcd-1" + unread, "dev-etcd-2" + unread}, unreadWaits
			},
		},
		"one of three that answers": {
			members: 3, options: []etcdtest.Option{etcdtest.Down(1), etcdtest.Down(2)},
			want: func(r *reading) {
				r.Answers, r.Vote, r.Serve, r.Ready, r.Updated = false, 1, 0, 0, "0 of 3"
				r.Say, r.Waits = []string{"dev-etcd-0" + unread, "dev-etcd-1" + silent, "dev-etcd-2" + silent}, unreadWaits
			},
		},
		"a lost quorum of one": {
			members: 1, options: []etcdtest.Option{etcdtest.Down(0)},
			want: func(r *reading) {
				r.Answers, r.Vote, r.Serve, r.Ready, r.Updated = false, 0, 0, 0, "0 of 1"
				r.Say, r.Waits = []string{"dev-etcd-0" + silent}, "the etcd in Pod dev-etcd-0 runs, and does not answer yet"
			},
		},
		"a full etcd whose quorum is lost": {
			members: 1, options: []etcdtest.Option{etcdtest.QuorumLost(), etcdtest.Full()},
			want: func(r *reading) {
				r.Answers, r.Serve, r.Ready, r.Updated, r.Alarms = false, 0, 0, "0 of 1", []string{"NOSPACE"}
				r.Say, r.Waits = []string{"dev-etcd-0" + unread}, unreadWaits
			},
		},
		"a full etcd": {
			members: 1, options: []etcdtest.Option{etcdtest.Full()},
			want: func(r *reading) { r.Alarms = []string{"NOSPACE"} },
		},
		"a pod that no node takes": {
			members: 3, options: []etcdtest.Option{etcdtest.Unscheduled(2, full)},
			want: func(r *reading) {
				r.Serve, r.Ready, r.Updated, r.Unstarted = 2, 2, "2 of 3", []string{"dev-etcd-2 is not scheduled: " + full}
			},
		},
		"a pod whose image is not there": {
			members: 1, options: []etcdtest.Option{etcdtest.Waiting(0, "ImagePullBackOff", image)},
			want: func(r *reading) {
				r.Answers, r.Vote, r.Serve, r.Ready, r.Updated = false, 0, 0, 0, "0 of 1"
				r.Unstarted, r.Waits = []string{"dev-etcd-0 waits: ImagePullBackOff: " + image}, "Pod dev-etcd-0 does not answer"
			},
		},
		"a roll under way": {
			members: 3, changed: true, options: []etcdtest.Option{etcdtest.Rolling(0, 1)},
			want: func(r *reading) { r.Updated = "1 of 3" },
		},
		"a roll that no pod has begun": {
			members: 1, changed: true, options: []etcdtest.Option{etcdtest.Rolling(0)},
			want: func(r *reading) { r.Updated = "0 of 1" },
		},
		"a status behind its generation": {
			members: 1, changed: true, options: []etcdtest.Option{etcdtest.Unobserved()},
			want: func(r *reading) { r.Updated = "unknown" },
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t, c.members)
			n.apply()
			n.serve()
			if c.changed {
				n.changesTheTemplate()
			}
			n.serve(c.options...)
			want := atRest(int(c.members))
			c.want(&want)
			n.expect("under the option", want)
			n.serve()
			n.expect("after it", atRest(int(c.members)))
			if s := n.set().Status; s.CurrentRevision != s.UpdateRevision {
				t.Errorf("at rest the StatefulSet has the revisions %s and %s", s.CurrentRevision, s.UpdateRevision)
			}
		})
	}
}

func TestWhatNoClusterCouldShowIsRefusedBeforeAnyWrite(t *testing.T) {
	t.Parallel()
	served := func(n *tenant) { n.serve() }
	changed := func(n *tenant) {
		n.serve()
		n.changesTheTemplate()
	}
	rolls := func(n *tenant) {
		changed(n)
		n.serve(etcdtest.Rolling(0, 1))
	}
	ended := etcdtest.Ended(0, corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"})
	for name, c := range map[string]struct {
		members int32
		before  func(*tenant)
		options []etcdtest.Option
		says    string
	}{
		"a quorum lost before a cluster":                           {3, nil, []etcdtest.Option{etcdtest.QuorumLost()}, "no etcd cluster on record"},
		"an alarm that no member names":                            {1, served, []etcdtest.Option{etcdtest.Full(), etcdtest.Down(0)}, "could name an alarm"},
		"an alarm of members that have not joined":                 {3, nil, []etcdtest.Option{etcdtest.Full(), etcdtest.Down(0)}, "could name an alarm"},
		"a member beyond those wanted":                             {1, served, []etcdtest.Option{etcdtest.Down(1)}, "has no member 1"},
		"a roll without a template before":                         {1, served, []etcdtest.Option{etcdtest.Rolling(0)}, "no Pod dev-etcd-0 stands so"},
		"a roll that takes a pod back":                             {3, rolls, []etcdtest.Option{etcdtest.Rolling(1, 2)}, "no Pod dev-etcd-2 stands so"},
		"a pod of a template before that never was made":           {3, nil, []etcdtest.Option{etcdtest.Rolling(0)}, "no Pod dev-etcd-0 stands so"},
		"a status before the newest generation, which it has seen": {3, served, []etcdtest.Option{etcdtest.Unobserved()}, "is of its newest generation"},
		"a pod made anew before the newest generation is observed": {1, changed, []etcdtest.Option{etcdtest.Unobserved(), etcdtest.Unscheduled(0, "no node")}, "no Pod dev-etcd-0 stands so"},
		"a loop of a container that never ended":                   {1, served, []etcdtest.Option{etcdtest.Waiting(0, "CrashLoopBackOff", "back-off 10s")}, "has not ended"},
		"a line on a member that serves":                           {1, served, []etcdtest.Option{etcdtest.Says(0, "its etcd does not answer")}, "member 0 of StatefulSet dev-etcd serves"},
		"a pod without a node whose etcd is down":                  {1, served, []etcdtest.Option{etcdtest.Unscheduled(0, "no node"), etcdtest.Down(0)}, "no node takes Pod dev-etcd-0"},
		"a pod without a node whose container waits":               {1, served, []etcdtest.Option{etcdtest.Unscheduled(0, "no node"), etcdtest.Waiting(0, "ErrImagePull", "no image")}, "no node takes Pod dev-etcd-0"},
		"a pod without a node whose container ended":               {1, served, []etcdtest.Option{etcdtest.Unscheduled(0, "no node"), ended}, "no node takes Pod dev-etcd-0"},
		"an etcd that is down in a container that waits":           {1, served, []etcdtest.Option{etcdtest.Waiting(0, "ErrImagePull", "no image"), etcdtest.Down(0)}, "the container of Pod dev-etcd-0 waits"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t, c.members)
			n.apply()
			if c.before != nil {
				c.before(n)
			}
			var sent testenv.Requests
			n.c = sent.Writes(n.c)
			if err := n.try(c.options...); err == nil || !strings.Contains(err.Error(), c.says) {
				t.Errorf("it is answered with %v, want %q", err, c.says)
			}
			if requests := sent.Take(); len(requests) != 0 {
				t.Errorf("before the refusal it sends %q", requests)
			}
		})
	}
}

func TestAStatusBehindItsGenerationStaysAsItWas(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 3)
	n.apply()
	n.serve()
	before := n.set().Status
	n.changesTheTemplate()
	n.serve(etcdtest.Unobserved(), etcdtest.Down(1))
	if diff := cmp.Diff(before, n.set().Status); diff != "" {
		t.Errorf("before the newest generation is observed the status changes:\n%s", diff)
	}
}

func TestAClaimCarriesTheTemplatesLabelsAndAnnotations(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 3)
	n.apply()
	n.serve()
	template, claims := n.set().Spec.VolumeClaimTemplates[0], n.claims()
	if len(claims) != 3 {
		t.Fatalf("three members have %d claims", len(claims))
	}
	for i, claim := range claims {
		if claim.Name != contract.EtcdClaimName("dev", i) || !reflect.DeepEqual(claim.Labels, template.Labels) || !reflect.DeepEqual(claim.Annotations, template.Annotations) {
			t.Errorf("claim %s has the labels %v and the annotations %v, want %v and %v", claim.Name, claim.Labels, claim.Annotations, template.Labels, template.Annotations)
		}
	}
	if len(template.Labels) == 0 || template.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != "fast" {
		t.Errorf("the template has the labels %v and the annotations %v", template.Labels, template.Annotations)
	}
}

func (n *tenant) isServedByAManager(through client.Client) {
	n.t.Helper()
	mgr, err := ctrl.NewManager(env.Admin(), ctrl.Options{
		Scheme: env.Scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Controller: config.Controller{SkipNameValidation: new(true)},
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{n.in.ControlPlane.Namespace: {}}},
	})
	if err != nil {
		n.t.Fatal(err)
	}
	if err := etcdtest.SetupWithManager(mgr, through); err != nil {
		n.t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	n.t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			n.t.Error(err)
		}
	})
}

func TestAManagerFinishesWhatAFailedWriteLeft(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 1)
	var sent testenv.Requests
	var left atomic.Int32
	sent.Answer = func(string) error {
		if left.Add(-1) == 0 {
			return errors.New("injected: the API server does not answer")
		}
		return nil
	}
	n.isServedByAManager(sent.Writes(env.Client))
	n.apply()
	failed := 0
	for ; left.Load() <= 0; failed++ {
		left.Store(int32(failed) + 1)
		n.changesTheTemplate()
		testenv.Eventually(t, func() error {
			set, pods, records := n.set(), n.pods(), n.records()
			if set.Status.ObservedGeneration != set.Generation || len(pods) != 1 || records.Says == nil || records.Says.Members[0].Pod != pods[0].UID {
				return fmt.Errorf("after write %d has failed the status is of the generation %d of %d, and etcd-says has %+v", failed+1, set.Status.ObservedGeneration, set.Generation, records.Says)
			}
			return nil
		})
		n.expect(fmt.Sprintf("after write %d has failed", failed+1), atRest(1))
	}
	if failed < 5 {
		t.Errorf("a pass over another template has %d writes, which is not all of them", failed)
	}
}

func TestAManagerLeavesWhatACallLeaves(t *testing.T) {
	t.Parallel()
	driven, called := newTenant(t, 1), newTenant(t, 1)
	var holds atomic.Bool
	held, goOn := make(chan struct{}), make(chan struct{})
	sent := testenv.Requests{Answer: func(string) error {
		if holds.CompareAndSwap(true, false) {
			close(held)
			<-goOn
		}
		return nil
	}}
	driven.isServedByAManager(sent.Writes(env.Client))
	same := func(when string) {
		t.Helper()
		called.serve()
		want := called.leaves()
		testenv.Eventually(t, func() error {
			if diff := cmp.Diff(want, driven.leaves()); diff != "" {
				return fmt.Errorf("%s the manager leaves other objects (-call +manager):\n%s", when, diff)
			}
			return nil
		})
	}
	both := func(change func(*tenant)) {
		for _, n := range []*tenant{driven, called} {
			change(n)
		}
	}
	both(func(n *tenant) { n.apply() })
	same("for a new StatefulSet")
	both(func(n *tenant) { n.changesTheTemplate() })
	same("for another template")
	both(func(n *tenant) {
		n.in.ControlPlane.Spec.HighAvailability.FailureTolerance = "Node"
		n.apply()
	})
	same("for three members")
	if one, other := driven.pods()[0].Status.PodIP, called.pods()[0].Status.PodIP; one == other {
		t.Errorf("the first pods of two tenants have the one address %s", one)
	}

	holds.Store(true)
	driven.changesTheTemplate()
	<-held
	served := make(chan error, 1)
	go func() { served <- driven.try(etcdtest.Down(1)) }()
	time.Sleep(300 * time.Millisecond)
	close(goOn)
	if err := <-served; err != nil {
		t.Fatal(err)
	}
	later := driven.in
	later.ControlPlane = later.ControlPlane.DeepCopy()
	later.ControlPlane.Name, later.ControlPlane.UID = "later", uuid.NewUUID()
	if _, err := etcdtest.Apply(t.Context(), env.Client, later); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		set := &appsv1.StatefulSet{}
		if err := env.Client.Get(t.Context(), client.ObjectKey{Namespace: later.ControlPlane.Namespace, Name: "later-etcd"}, set); err != nil {
			return err
		}
		if records, err := etcd.RecordsOf(set); err != nil || records.Formed == nil {
			return fmt.Errorf("the manager has not served a later StatefulSet: %+v, %w", records, err)
		}
		return nil
	})
	down := atRest(3)
	down.Serve, down.Ready, down.Updated, down.Say = 2, 2, "2 of 3", []string{"dev-etcd-1 its etcd does not answer: timed out"}
	driven.expect("with a member down, once the manager has passed", down)

	both(func(n *tenant) {
		if err := n.c.Delete(t.Context(), n.set()); err != nil {
			t.Fatal(err)
		}
	})
	testenv.Eventually(t, func() error {
		if pods := driven.pods(); len(pods) != 0 {
			return fmt.Errorf("without its StatefulSet %d pods stand", len(pods))
		}
		return nil
	})
	if pods := called.pods(); len(pods) != 3 {
		t.Errorf("without a manager %d pods stand beside no StatefulSet, want three", len(pods))
	}
}

var times = regexp.MustCompile(`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ`)

func (n *tenant) leaves() string {
	n.t.Helper()
	var names []string
	named := func(value, name string) {
		if value != "" {
			names = append(names, value, name)
		}
	}
	named(n.in.ControlPlane.Namespace, "<namespace>")
	named(string(n.in.ControlPlane.UID), "<the ControlPlane>")
	named(string(n.in.Class.UID), "<the class>")
	set := n.set()
	named(string(set.UID), "<the StatefulSet>")
	named(set.Status.UpdateRevision, "<the newest revision>")
	named(set.Status.CurrentRevision, "<the revision before>")
	if records := n.records(); records.Formed != nil {
		named(records.Formed.Cluster.String(), "<the cluster>")
		for _, voter := range records.Formed.Voters {
			named(voter.ID.String(), "<"+voter.Name+">")
		}
	}
	objects := []client.Object{set}
	for _, pod := range n.pods() {
		named(string(pod.UID), "<"+pod.Name+">")
		named(pod.Status.PodIP, "<the address of "+pod.Name+">")
		objects = append(objects, &pod)
	}
	for _, claim := range n.claims() {
		named(string(claim.UID), "<"+claim.Name+">")
		objects = append(objects, &claim)
	}
	var written strings.Builder
	for _, obj := range objects {
		obj.SetManagedFields(nil)
		obj.SetResourceVersion("")
		text, err := json.MarshalIndent(obj, "", " ")
		if err != nil {
			n.t.Fatal(err)
		}
		written.Write(text)
	}
	return times.ReplaceAllString(strings.NewReplacer(names...).Replace(written.String()), "<a time>")
}

func TestASecondServeWritesNothing(t *testing.T) {
	t.Parallel()
	for name, options := range map[string][]etcdtest.Option{
		"at rest":            nil,
		"with a member down": {etcdtest.Down(1), etcdtest.Ended(2, corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled", FinishedAt: metav1.Now()})},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t, 3)
			n.apply()
			n.serve(options...)
			var sent testenv.Requests
			n.c = sent.Writes(n.c)
			n.serve(options...)
			if requests := sent.Take(); len(requests) != 0 {
				t.Errorf("a second one sends %q", requests)
			}
		})
	}
}

func TestAServeThatEndsAfterAnyWriteIsFinishedByTheNext(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 3)
	n.apply()
	whole, cut, left := n.c, errors.New("cut short"), 0
	var sent testenv.Requests
	sent.Answer = func(string) error {
		if left--; left < 0 {
			return cut
		}
		return nil
	}
	n.c = sent.Writes(whole)
	calls := 0
	for err := cut; err != nil; calls++ {
		if !errors.Is(err, cut) || calls > 50 {
			t.Fatalf("call %d ends with %v", calls, err)
		}
		left = 1
		err = n.try()
	}
	if calls < 10 {
		t.Errorf("with one write each, %d calls were enough", calls)
	}
	n.expect("after calls of one write each", atRest(3))
}

func TestServeGoesOnBesideABuilderThatWrites(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 3)
	n.apply()
	n.serve()
	n.in.ControlPlane.Spec.HighAvailability = lodiav1alpha1.HighAvailability{}
	n.apply()
	direct, conflicts := n.c, 0
	n.c = interceptor.NewClient(direct, interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if conflicts == 0 {
			n.in.Revision = "the next"
			if _, err := etcdtest.Apply(ctx, direct, n.in); err != nil {
				return err
			}
		}
		err := c.Patch(ctx, obj, patch, opts...)
		if apierrors.IsConflict(err) {
			conflicts++
		}
		return err
	}})
	n.serve()
	n.expect("after a conflict", atRest(1))
	if revision := etcd.Revision(n.set()); conflicts != 1 || revision != "the next" {
		t.Errorf("after %d conflicts the StatefulSet is of the operator %q", conflicts, revision)
	}
}

func TestMember0BeginsAClusterAndMembersJoinAndLeaveThroughItsQuorum(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 3)
	n.apply()
	for when, options := range map[string][]etcdtest.Option{
		"before a member runs": {etcdtest.Down(0), etcdtest.Unscheduled(1, "no node"), etcdtest.Waiting(2, "ErrImagePull", "no image")},
		"before member 0 runs": {etcdtest.Down(0)},
	} {
		n.serve(options...)
		if records := n.records(); records.Born != nil || records.Formed != nil || records.Says.Cluster != nil || len(records.Says.Members) != 3 {
			t.Errorf("%s %v, %+v and %+v are on record", when, records.Born, records.Formed, records.Says)
		}
	}
	all, alone := []string{"dev-etcd-0", "dev-etcd-1", "dev-etcd-2"}, []string{"dev-etcd-0"}
	votes := func(when string, want ...string) {
		t.Helper()
		var names []string
		for _, voter := range n.records().Formed.Voters {
			names = append(names, voter.Name)
		}
		if !slices.Equal(names, want) {
			t.Errorf("%s the voters on record are %v, want %v", when, names, want)
		}
	}
	n.serve(etcdtest.Down(1), etcdtest.Down(2))
	votes("beside two that have never served", alone...)

	n.serve(etcdtest.Down(0))
	votes("while the only voter is down", alone...)
	waiting := reading{Formed: true, Updated: "0 of 3", Waits: "the etcd in Pod dev-etcd-0 runs, and does not answer yet"}
	waiting.Say = []string{"dev-etcd-0 its etcd does not answer: timed out", "dev-etcd-1 it waits for a word", "dev-etcd-2 it waits for a word"}
	n.expect("while the only voter is down", waiting)
	if member := n.records().Says.Members[1]; member.State != etcdpage.StateNoData {
		t.Errorf("a member that waits to join says %+v", member)
	}

	n.serve(etcdtest.Down(2))
	votes("once one has joined", "dev-etcd-0", "dev-etcd-1")
	n.serve(etcdtest.Down(1))
	if says := n.records().Says; says.Cluster != nil || says.Members[0].Serves {
		t.Errorf("with one of two voters down etcd-says has %+v", says)
	}

	n.serve()
	n.serve(etcdtest.Down(1))
	votes("once each has served", all...)

	n.in.ControlPlane.Spec.HighAvailability = lodiav1alpha1.HighAvailability{}
	n.apply()
	n.serve(etcdtest.Down(0))
	votes("while the one that is to stay is down", all...)
	down := atRest(3)
	down.Serve, down.Ready, down.Updated, down.Say = 2, 2, "2 of 3", []string{"dev-etcd-0 its etcd does not answer: timed out"}
	n.expect("while the one that is to stay is down", down)
	n.serve()
	votes("after a shrink", alone...)
	n.expect("after a shrink", atRest(1))
	if pods := n.pods(); len(pods) != 1 {
		t.Errorf("after a shrink %d pods stand", len(pods))
	}
}

func TestAShrinkTakesReplicasAndVotersInOneWrite(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 3)
	n.apply()
	n.serve()
	n.in.ControlPlane.Spec.HighAvailability = lodiav1alpha1.HighAvailability{}
	n.apply()
	var sent testenv.Requests
	sent.Answer = func(request string) error {
		if replicas, voters := *n.set().Spec.Replicas, n.records().Formed.Voters; int(replicas) != len(voters) {
			t.Errorf("before %q there are %d replicas, and the voters on record are %+v", request, replicas, voters)
		}
		return nil
	}
	n.c = sent.Writes(n.c)
	n.serve()
	n.expect("after a shrink", atRest(1))
}

func TestPodsEndAfterTheirStatefulSetAndTheirClaimsStay(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 1)
	n.apply()
	n.serve()
	first, ns := n.pods()[0].UID, n.in.ControlPlane.Namespace
	collect := func() {
		t.Helper()
		if err := etcdtest.Collect(t.Context(), n.c, ns, "dev"); err != nil {
			t.Fatal(err)
		}
	}
	collect()
	if pods := n.pods(); len(pods) != 1 || pods[0].UID != first {
		t.Errorf("under its StatefulSet the pod %s became %+v", first, pods)
	}
	if err := n.c.Delete(t.Context(), n.set(), client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
		t.Fatal(err)
	}
	n.serve(etcdtest.Down(0))
	marked := atRest(1)
	marked.Updated = "unknown"
	n.expect("while its StatefulSet is being deleted", marked)
	ending := n.set()
	ending.Finalizers = nil
	if err := n.c.Update(t.Context(), ending); err != nil {
		t.Fatal(err)
	}
	if err := n.try(); !apierrors.IsNotFound(err) {
		t.Errorf("an etcd without a StatefulSet is served with %v", err)
	}
	collect()
	if pods, claims := n.pods(), n.claims(); len(pods) != 0 || len(claims) != 1 {
		t.Errorf("without the StatefulSet there are %d pods and %d claims, want none and one", len(pods), len(claims))
	}
	n.apply()
	n.serve()
	n.expect("made anew over the claim", atRest(1))
	if records := n.records(); records.Formed.From != etcd.FromFound || records.Says.Started != nil {
		t.Errorf("over the claim the cluster is on record as %+v, started by %+v", records.Formed, records.Says.Started)
	}
}

func TestAMemberWhoseClaimIsBeingDeletedHasNoPodAndDoesNotAnswer(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 3)
	n.apply()
	n.serve()
	if err := n.c.Delete(t.Context(), &n.claims()[1]); err != nil {
		t.Fatal(err)
	}
	n.changesTheTemplate()
	n.serve()
	pods, status, member := n.pods(), n.set().Status, n.records().Says.Members[1]
	if len(pods) != 2 || status.Replicas != 2 || status.ReadyReplicas != 2 || member.Pod != "" || member.Serves {
		t.Errorf("without member 1 there are %d pods, the StatefulSet counts %+v, and etcd-says has %+v", len(pods), status, member)
	}
	if err := n.c.Delete(t.Context(), &n.claims()[2]); err != nil {
		t.Fatal(err)
	}
	n.in.ControlPlane.Spec.HighAvailability = lodiav1alpha1.HighAvailability{}
	n.apply()
	n.serve()
	if set, records := n.set(), n.records(); *set.Spec.Replicas != 3 || set.Status.ReadyReplicas != 0 || records.Says.Cluster != nil || len(records.Formed.Voters) != 3 {
		t.Errorf("without the quorum a shrink leaves %d replicas, %d ready, the voters %+v and %+v", *set.Spec.Replicas, set.Status.ReadyReplicas, records.Formed.Voters, records.Says)
	}
}

func TestTheClaimOfTheOnlyMemberIsNamedWhileItIsBeingDeleted(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 1)
	n.apply()
	n.serve()
	if err := n.c.Delete(t.Context(), &n.claims()[0]); err != nil {
		t.Fatal(err)
	}
	marked := atRest(1)
	marked.Waits = "PersistentVolumeClaim data-dev-etcd-0 is marked for deletion, and its data goes with Pod dev-etcd-0: save the data before the pod ends"
	n.serve()
	n.expect("under the pod", marked)
	n.changesTheTemplate()
	n.serve()
	if pods, waits := n.pods(), n.records().Says.Waits; len(pods) != 0 || waits != "StatefulSet dev-etcd has no Pod dev-etcd-0 yet" {
		t.Errorf("once the pod is gone there are %d pods, and etcd-says waits for %q", len(pods), waits)
	}
}

func TestAPodThatIsBeingDeletedOrLosesItsImageIsAnother(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 1)
	n.apply()
	n.serve()
	first := n.pods()[0]
	if err := n.c.Delete(t.Context(), &first); err != nil {
		t.Fatal(err)
	}
	n.serve()
	n.expect("after the pod was deleted", atRest(1))
	second := n.pods()[0]
	n.serve(etcdtest.Waiting(0, "ErrImagePull", "no image"))
	if third := n.pods()[0]; second.UID == first.UID || third.UID == second.UID {
		t.Errorf("the pods are %s, %s once it was deleted, and %s once its image is gone", first.UID, second.UID, third.UID)
	}
}

func TestAContainersLastEndStaysWithItsPod(t *testing.T) {
	t.Parallel()
	n := newTenant(t, 1)
	n.apply()
	n.serve()
	ended := func() (corev1.ContainerStatus, corev1.PodPhase) {
		t.Helper()
		pod := n.pods()[0]
		return pod.Status.ContainerStatuses[0], pod.Status.Phase
	}
	end := corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: `{"ended":{"who":"helper","reason":"no room"}}`, FinishedAt: metav1.Now()}
	n.serve(etcdtest.Ended(0, end))
	n.serve()
	n.expect("after its container ended", atRest(1))
	if container, phase := ended(); container.RestartCount != 1 || container.LastTerminationState.Terminated == nil || container.LastTerminationState.Terminated.Message != end.Message || phase != corev1.PodRunning {
		t.Errorf("after an end Pod dev-etcd-0 is %s with %+v", phase, container)
	}
	end.ExitCode = 2
	n.serve(etcdtest.Ended(0, end), etcdtest.Waiting(0, "CrashLoopBackOff", "back-off 10s"))
	if container, phase := ended(); container.RestartCount != 2 || container.LastTerminationState.Terminated.ExitCode != 2 || container.State.Waiting == nil || phase != corev1.PodRunning {
		t.Errorf("in a loop of ends Pod dev-etcd-0 is %s with %+v", phase, container)
	}
	n.changesTheTemplate()
	n.serve()
	if container, _ := ended(); container.RestartCount != 0 || container.LastTerminationState.Terminated != nil {
		t.Errorf("the next pod has %+v", container)
	}
}

func TestAnEtcdInAFakeClientIsServedToo(t *testing.T) {
	t.Parallel()
	n := tenantIn(t, fake.NewClientBuilder().WithScheme(env.Scheme).WithStatusSubresource(&appsv1.StatefulSet{}, &corev1.Pod{}).Build(), "fake", 3)
	n.apply()
	n.serve()
	n.expect("in a fake client", atRest(3))
	n.changesTheTemplate()
	n.serve(etcdtest.Rolling(0))
	rolling := atRest(3)
	rolling.Updated = "2 of 3"
	n.expect("rolling in a fake client", rolling)
}
