// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testenv"
)

func newTenantOfThreeOnDisks(t *testing.T) *tenant {
	t.Helper()
	class := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{GenerateName: "disks-"}, Provisioner: "disks.example.com"}
	if err := env.Client.Create(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	return newTenantOfThreeWith(t, func(set *appsv1.StatefulSet) {
		set.Spec.VolumeClaimTemplates[0].Spec.StorageClassName = &class.Name
		set.Spec.Template.Spec.NodeSelector = map[string]string{etcdtest.NodeLabel: set.Namespace}
	})
}

func (n *tenant) stays(count int) {
	n.t.Helper()
	for _, request := range n.passes(count) {
		if request != "patch StatefulSet dev-etcd" {
			n.t.Errorf("it sends %q", request)
		}
	}
	list, err := n.lists()
	if err != nil {
		n.t.Fatal(err)
	}
	records := n.records()
	if len(list.Members) != etcd.MostMembers || len(records.Formed.Voters) != etcd.MostMembers || records.Formed.Ends != nil {
		n.t.Errorf("the list has %d members, and the record is %+v", len(list.Members), records.Formed)
	}
	if strings.Contains(records.Says.Waits, "leaves the etcd cluster") {
		n.t.Errorf("it waits for %q", records.Says.Waits)
	}
	for i := range etcd.MostMembers {
		if claim := n.claimOf(i); !claim.DeletionTimestamp.IsZero() {
			n.t.Errorf("the claim %s ends", claim.Name)
		}
	}
}

func (n *tenant) pauses(is bool) {
	n.t.Helper()
	n.get(n.in.ControlPlane, "dev")
	n.in.ControlPlane.Spec.Paused = new(is)
	if err := env.Client.Update(n.t.Context(), n.in.ControlPlane); err != nil {
		n.t.Fatal(err)
	}
}

func (w *writer) lostByAny() {
	w.n.t.Helper()
	for i := range etcd.MostMembers {
		if err := w.lostBy(i); err != nil {
			w.n.t.Errorf("member %d: %v", i, err)
		}
	}
}

func TestAMemberWhoseNodeIsCutOffVotesAgainOnAnotherAndItsOldEtcdGivesNothing(t *testing.T) {
	t.Parallel()
	n := newTenantOfThreeOnDisks(t)
	w := n.writes()
	testenv.Eventually(t, func() error { return w.lostBy(2) })
	pod, claim, id := n.podOf(2), n.claimOf(2), n.records().Formed.Voters[2].ID
	n.kubelet.CutOff(pod.Spec.NodeName)
	n.stays(2)
	n.after(5 * time.Minute)
	n.stays(3)
	if waits := n.waits(); waits != "Pod dev-etcd-2 is to be made anew, since its Node has not been Ready for 5m, and waits for a Node that takes it with a new volume" {
		t.Errorf("without another Node it waits for %q", waits)
	}
	if says := n.records().Says.Members[2].Says; says != "its Node "+pod.Spec.NodeName+" is not Ready" {
		t.Errorf("the member says %q", says)
	}

	n.kubelet.AddNode()
	n.restart()
	n.stays(2)
	n.pauses(true)
	n.stays(1)
	n.after(time.Hour)
	n.pauses(false)
	n.stays(2)
	n.after(5*time.Minute - 1)
	n.stays(2)
	n.after(1)
	if err := env.Client.Delete(t.Context(), n.podOf(2)); err != nil {
		t.Fatal(err)
	}
	var order []string
	sent := n.until("the three vote again", func() bool {
		list, err := n.lists()
		if err != nil {
			t.Fatal(err)
		}
		next := n.claimOf(2)
		n.notes(&order, "off the list", !slices.ContainsFunc(list.Members, func(m *etcdserverpb.Member) bool { return m.GetID() == uint64(id) }))
		n.notes(&order, "the claim ends", next.UID != claim.UID || !next.DeletionTimestamp.IsZero())
		n.notes(&order, "another pod", n.podOf(2).UID != pod.UID)
		return n.vote(3)
	})
	if want := []string{"off the list", "the claim ends", "another pod"}; !slices.Equal(order, want) {
		t.Errorf("the order is %q, want %q, by %q", order, want, sent)
	}
	next := n.podOf(2)
	if next.Spec.NodeName == pod.Spec.NodeName || n.claimOf(2).UID == claim.UID {
		t.Errorf("the next pod is on Node %s with the claim %s, as the one before", next.Spec.NodeName, n.claimOf(2).UID)
	}
	w.lostByAny()

	from := etcd.Client{Secrets: env.Client, Dial: n.kubelet.DialOnItsNode}
	gives := func(reached string) {
		t.Helper()
		answer, err := from.Ask(t.Context(), "dev", n.set(), pod)
		if err == nil && (answer.NotRead == nil || answer.Members != nil || answer.Leader != 0) {
			t.Errorf("%s the old etcd gives %+v", reached, answer)
		}
	}
	if page, err := from.Page(t.Context(), pod); err != nil || page.State != etcdpage.StateRuns {
		t.Errorf("on the Node that is cut off the old pod shows %+v, %v", page, err)
	}
	gives("cut off")
	n.kubelet.Reconnect(pod.Spec.NodeName)
	testenv.EventuallyWithin(t, 30*time.Second, func() error {
		gives("back")
		if page, err := from.Page(t.Context(), pod); err == nil && page.State == etcdpage.StateRuns {
			return errors.New("the old etcd still runs")
		}
		return nil
	})
	n.until("the three still vote", func() bool { return n.vote(3) })
	w.ends()
	w.lostByAny()
}

func TestAMemberOnALostNodeIsMadeAnew(t *testing.T) {
	t.Parallel()
	for name, under := range map[string]func(*tenant) (ends func()){
		"where each request first fails and the controller ends after it": func(n *tenant) func() {
			n.failsEachRequestFirst()
			return func() { n.ends = true }
		},
		"by two controllers of which one is behind": func(n *tenant) func() { return n.besideAnother() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenantOfThreeOnDisks(t)
			w := n.writes()
			n.kubelet.AddNode()
			pod, claim := n.podOf(2), n.claimOf(2)
			n.kubelet.CutOff(pod.Spec.NodeName)
			ends := under(n)
			for range 100 {
				if next := n.podOf(2).UID; next != "" && next != pod.UID && n.claimOf(2).UID != claim.UID {
					break
				}
				if _, sent := n.pass(); len(sent) > 0 {
					n.restart()
				} else {
					n.run()
					n.after(time.Minute)
				}
			}
			ends()
			n.until("the three vote again", func() bool { return n.vote(3) })
			if n.claimOf(2).UID == claim.UID {
				t.Error("it votes on the claim on the Node that is cut off")
			}
			w.ends()
			w.lostByAny()
		})
	}
}

func TestAMemberWithoutItsNodeOrItsVolumeVotesAgainOnANewOne(t *testing.T) {
	t.Parallel()
	n := newTenantOfThreeOnDisks(t)
	w := n.writes()
	pod, claim := n.podOf(2), n.claimOf(2)
	n.kubelet.RemoveNode(pod.Spec.NodeName)
	n.kubelet.AddNode()
	n.stays(3)
	next := n.podOf(2)
	if next.UID == pod.UID || next.Spec.NodeName != "" {
		t.Fatalf("the next pod %s has the Node %q", next.UID, next.Spec.NodeName)
	}
	n.clock.SetTime(next.CreationTimestamp.Add(time.Minute - 1))
	n.stays(2)
	n.after(1)
	n.until("the third votes again", func() bool { return n.vote(3) })
	if n.claimOf(2).UID == claim.UID {
		t.Error("it votes on the claim whose volume lies on the Node that is gone")
	}

	claim = n.claimOf(1)
	n.kubelet.LoseVolume(claim)
	n.stays(2)
	n.after(time.Minute - 1)
	n.stays(2)
	n.after(1)
	n.until("the second votes again", func() bool { return n.vote(3) && n.claimOf(1).UID != claim.UID })
	w.ends()
	w.lostByAny()
}

func isNode(obj runtime.Object) bool { _, is := obj.(*corev1.Node); return is }

func areNodes(obj runtime.Object) bool { _, is := obj.(*corev1.NodeList); return is }

func isClass(obj runtime.Object) bool { _, is := obj.(*storagev1.StorageClass); return is }

func TestNoMemberIsMadeAnewWhileItsNodeItsClassOrTheNodesCannotBeRead(t *testing.T) {
	t.Parallel()
	n := newTenantOfThreeOnDisks(t)
	n.kubelet.AddNode()
	away := func(is func(runtime.Object) bool) func(runtime.Object) error {
		return func(obj runtime.Object) error {
			if is(obj) {
				return apierrors.NewInternalError(errors.New("the API server is away"))
			}
			return nil
		}
	}

	staysWithout := func(is func(runtime.Object) bool) {
		t.Helper()
		n.reads = away(is)
		for range 3 {
			n.stays(1)
			n.after(time.Hour)
		}
		n.reads = nil
	}

	node := n.podOf(2).Spec.NodeName
	n.kubelet.CutOff(node)
	staysWithout(isNode)
	n.kubelet.Reconnect(node)
	n.until("the three serve again", func() bool { return n.vote(3) })

	n.kubelet.LoseVolume(n.claimOf(1))
	for _, is := range []func(runtime.Object) bool{isClass, areNodes} {
		staysWithout(is)
	}
}

func TestWhatSavesTheClaimIsReadRightBeforeItsDeletion(t *testing.T) {
	t.Parallel()
	n := newTenantOfThreeOnDisks(t)
	w := n.writes()
	another := n.kubelet.AddNode()
	claim, pod := n.claimOf(2), n.podOf(2)
	n.kubelet.CutOff(pod.Spec.NodeName)
	n.passes(1)
	n.after(5 * time.Minute)
	n.until("the record has lost the member", func() bool { return len(n.records().Formed.Voters) == 2 })
	sendsNothingWhere := func(what string, is func(runtime.Object) bool, happens func() error) {
		t.Helper()
		looks := 0
		n.reads = func(obj runtime.Object) error {
			if is(obj) {
				if looks++; looks == 2 {
					return happens()
				}
			}
			return nil
		}
		n.after(time.Minute)
		if _, sent := n.pass(); len(sent) != 0 || looks != 2 {
			t.Errorf("where %s, the pass sends %q after %d looks", what, sent, looks)
		}
		n.reads = nil
	}
	sendsNothingWhere("the Node that would take the pod is gone", areNodes, func() error {
		n.kubelet.RemoveNode(another)
		return nil
	})
	n.kubelet.AddNode()
	isItsNode := func(obj runtime.Object) bool {
		on, is := obj.(*corev1.Node)
		return is && on.Name == pod.Spec.NodeName
	}
	away := func() error { return apierrors.NewInternalError(errors.New("the API server is away")) }
	sendsNothingWhere("its own Node cannot be read", isItsNode, away)
	sendsNothingWhere("the Nodes cannot be listed", areNodes, away)
	sendsNothingWhere("its StorageClass cannot be read", isClass, away)
	sendsNothingWhere("its own Node is back", isItsNode, func() error {
		n.kubelet.Reconnect(pod.Spec.NodeName)
		return nil
	})
	n.until("the three vote again", func() bool { return n.vote(3) })
	if n.claimOf(2).UID != claim.UID {
		t.Error("it votes on another claim")
	}
	w.ends()
	w.lostByAny()
}

func TestAPodThatServesNobodyGoesFirstAndIsOnRecordBeforeItsDeletion(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	n.leads(0)
	const broken = "registry.example/etcd:broken"
	n.kubelet.NoImage = broken
	n.in.EtcdImage = broken
	n.build()
	n.passes(2)
	n.after(45 * time.Second)
	stuck := n.podOf(2).UID
	n.until("the third stands with an image that no registry has", func() bool {
		next := n.podOf(2).UID
		return next != "" && next != stuck
	})
	stuck = n.podOf(2).UID
	for range 3 {
		n.stays(1)
		n.after(10 * time.Minute)
	}

	n.in.EtcdImage = "registry.example/etcd:mended"
	n.build()
	n.restart()
	n.stays(3)
	n.after(10*time.Second - 1)
	n.stays(2)
	n.after(1)
	named := func() *etcd.Ending { return n.records().Formed.Ends }
	if sent := n.passes(1); !slices.Equal(sent, []string{"patch StatefulSet dev-etcd"}) || named() == nil || *named() != (etcd.Ending{Name: "dev-etcd-2", Pod: stuck}) {
		t.Fatalf("after ten seconds it sends %q, and the record names %+v to end, want the pod %s", sent, named(), stuck)
	}
	n.restart()
	if sent := n.passes(1); !slices.Equal(sent, []string{"patch StatefulSet dev-etcd"}) || named() != nil {
		t.Errorf("a controller that has not seen it long enough sends %q, and the record names %+v to end", sent, named())
	}
	n.after(10 * time.Second)
	sent := n.until("the three vote", func() bool { return n.vote(3) && named() == nil })
	if at := slices.Index(sent, "delete Pod dev-etcd-2"); at < 1 || sent[at-1] != "patch StatefulSet dev-etcd" ||
		slices.ContainsFunc(sent, func(request string) bool {
			return strings.Contains(request, "eviction") || request == "delete Pod dev-etcd-0" || request == "delete Pod dev-etcd-1"
		}) {
		t.Errorf("it sends %q", sent)
	}
	w.ends()
	w.lostByAny()
}

func TestTheRollGoesOnByThePodsStateWhileTheOperatorIsShutOut(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	n.shutOut = true
	n.buildsANewerTemplate()
	up := func() bool {
		n.t.Helper()
		for i := range etcd.MostMembers {
			pod := n.podOf(i)
			if len(pod.Status.ContainerStatuses) == 0 || !pod.Status.ContainerStatuses[0].Ready || !pod.DeletionTimestamp.IsZero() {
				return false
			}
		}
		return true
	}
	var evicted []string
	passes := func(count int) {
		t.Helper()
		for _, request := range n.passes(count) {
			if request != "patch StatefulSet dev-etcd" {
				evicted = append(evicted, request)
			}
		}
	}
	passes(2)
	n.after(time.Minute - 1)
	passes(2)
	if len(evicted) != 0 {
		t.Fatalf("within a minute it sends %q", evicted)
	}
	n.after(1)
	for _, i := range []string{"2", "1", "0"} {
		before := slices.Clone(evicted)
		passes(1)
		if before = append(before, "create eviction of Pod dev-etcd-"+i); !slices.Equal(evicted, before) {
			t.Fatalf("it sends %q, want %q, and waits for %q", evicted, before, n.waits())
		}
		n.until("the three are up", up)
		passes(2)
		n.after(45*time.Second - 1)
		passes(2)
		if !slices.Equal(evicted, before) {
			t.Fatalf("within 45 s of the last it sends %q", evicted)
		}
		n.after(1)
	}
	newest := n.set().Status.UpdateRevision
	for i := range etcd.MostMembers {
		if got := n.podOf(i).Labels[appsv1.ControllerRevisionHashLabelKey]; got != newest {
			t.Errorf("the pod %d is of the template %s, and the newest is %s", i, got, newest)
		}
	}
	n.shutOut = false
	n.until("the three vote", func() bool { return n.vote(3) })
	w.ends()
	w.lostByAny()
}

func TestWhileTheDatabaseIsFullAnOlderPodGoesOnlyForALargerQuota(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	w := n.writes()
	cp := &lodiav1alpha1.ControlPlane{}
	n.get(cp, "dev")
	cp.Status.Conditions = []metav1.Condition{{
		Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonSpaceExceeded, LastTransitionTime: metav1.Now(),
	}}
	if err := env.Client.Status().Update(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	first := n.pod().UID
	n.buildsANewerTemplate()
	if sent := n.passes(3); slices.Contains(sent, "create eviction of Pod dev-etcd-0") || n.pod().UID != first {
		t.Errorf("for a smaller quota it sends %q", sent)
	}
	if waits := n.waits(); waits != "Pod dev-etcd-0 is of an older template, and is not evicted while the etcd database has no space left" {
		t.Errorf("it waits for %q", waits)
	}
	n.in.Class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse("5Gi"))
	n.build()
	if sent := n.until("the newest pod serves", func() bool { return n.serves() && n.pod().UID != first }); !slices.Contains(sent, "create eviction of Pod dev-etcd-0") {
		t.Errorf("for a larger quota it sends %q", sent)
	}
	w.ends()
	if err := w.lostBy(0); err != nil {
		t.Error(err)
	}
}

func TestAPodWhoseCertificatesEndGoesWhileAnotherMemberIsAway(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	n.leads(0)
	const broken = "registry.example/etcd:broken"
	n.kubelet.NoImage = broken
	n.in.EtcdImage = broken
	n.build()
	n.passes(2)
	n.after(45 * time.Second)
	away := n.podOf(2).UID
	n.until("the third is away", func() bool { return n.podOf(2).UID != away })
	serves := n.podOf(1).UID
	n.clock.SetTime(time.Now())
	n.after(50 * time.Minute)
	n.stays(3)
	n.after(5 * time.Minute)
	if sent := n.passes(1); !slices.Equal(sent, []string{"patch StatefulSet dev-etcd"}) {
		t.Errorf("five minutes before the end of its certificates it sends %q", sent)
	}
	if ends := n.records().Formed.Ends; ends == nil || *ends != (etcd.Ending{Name: "dev-etcd-1", Pod: serves}) {
		t.Errorf("the record names %+v to end, want the pod %s", ends, serves)
	}
	n.restart()
	if sent := n.passes(1); !slices.Equal(sent, []string{"delete Pod dev-etcd-1"}) || n.podOf(1).DeletionTimestamp.IsZero() {
		t.Errorf("the next controller sends %q", sent)
	}

	n.in.EtcdImage = "registry.example/etcd:mended"
	n.build()
	n.until("the three vote", func() bool {
		n.after(5 * time.Second)
		return n.vote(3)
	})
	w.ends()
	w.lostByAny()
}
