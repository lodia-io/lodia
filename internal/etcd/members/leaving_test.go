// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/testenv"
)

func (n *tenant) shuts(i int) (opens func()) {
	n.t.Helper()
	n.shut = net.JoinHostPort(n.podOf(i).Status.PodIP, strconv.Itoa(etcdpage.PortClients))
	return func() { n.shut = "" }
}

func (n *tenant) entries() uint64 {
	n.t.Helper()
	var entries uint64
	if err := n.ask(0, func(ctx context.Context, etcd *clientv3.Client) error {
		status, err := etcd.Status(ctx, etcd.Endpoints()[0])
		if err == nil {
			entries = status.RaftIndex
		}
		return err
	}); err != nil {
		n.t.Error(err)
	}
	return entries
}

func TestWhileAMemberIsGoingNoOtherLeavesAndNoWriteIsLost(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		going int
		goes  func(*tenant)
	}{
		"the pod of the one that is to stay ends":   {0, func(n *tenant) { n.drains(0) }},
		"the claim of the one that is to stay ends": {0, func(n *tenant) { n.marksTheClaimOf(0) }},
		"the pod of another ends":                   {1, func(n *tenant) { n.drains(1) }},
		"the roll has evicted another": {2, func(n *tenant) {
			n.buildsANewerTemplate()
			n.passes(2)
			n.after(45 * time.Second)
			n.until("the roll evicts the third", func() bool { return n.podOf(2).DeletionTimestamp != nil })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenantOfThree(t)
			w := n.writes()
			n.leads(0)
			time.Sleep(longerThanEtcdsHealthInterval)
			c.goes(n)
			pod, claim := n.podOf(c.going).UID, n.claimOf(c.going).UID
			ends := func(obj client.Object, was metav1.Object) bool {
				return obj.GetUID() == was.GetUID() && !obj.GetDeletionTimestamp().IsZero()
			}
			n.wants(1)
			n.until("one votes", func() bool {
				goes := ends(n.podOf(c.going), &metav1.ObjectMeta{UID: pod}) || ends(n.claimOf(c.going), &metav1.ObjectMeta{UID: claim})
				if list, err := n.lists(); goes && err == nil && n.listed(list, c.going) != nil && len(list.Members) < etcd.MostMembers {
					t.Fatalf("beside member %d, which is going, the cluster has %d members", c.going, len(list.Members))
				}
				return n.vote(1)
			})
			w.ends()
			if err := w.lostBy(0); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAVoterLeavesByWhatTheAPIServerHasAndNotByTheCache(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	n.leads(0)
	n.passes(2)
	time.Sleep(longerThanEtcdsHealthInterval)
	asksNobodyToGoBy := func(what string, shows client.Object) {
		t.Helper()
		have, current := n.logs("", func() {}), n.members.Client
		n.members.Client = &stale{Client: current, shows: shows}
		n.pass()
		if n.members.Client = current; have(`"change"="remove`) {
			t.Errorf("where only the cache shows that %s, a voter is asked to leave", what)
		}
	}

	n.wants(1)
	before, looks, have := n.set(), 0, n.logs("", func() {})
	n.reads = func(obj runtime.Object) error {
		if _, is := obj.(*corev1.PersistentVolume); !is {
			return nil
		}
		if looks++; looks <= etcd.MostMembers {
			return nil
		}
		return apierrors.NewInternalError(errors.New("the API server is away"))
	}
	n.pass()
	if n.reads = nil; looks <= etcd.MostMembers || have(`"change"="remove`) {
		t.Errorf("where no volume can be read right before, which is asked %d times, a voter is asked to leave", looks)
	}
	n.wants(3)
	asksNobodyToGoBy("one member is wanted", before)

	pod := n.podOf(1)
	n.drains(1)
	n.wants(1)
	asksNobodyToGoBy("the pod of a voter that stays is not ending", pod)
	n.wants(3)
	n.untilGone()
	n.until("the three vote", func() bool { return n.vote(3) })
	time.Sleep(longerThanEtcdsHealthInterval)

	claim := n.claim()
	n.marksTheClaim()
	n.wants(1)
	asksNobodyToGoBy("the last copy's claim is not ending", claim)
}

func TestAShrinkWaitsUntilMemberZeroIsSound(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		loses func(*tenant)
		waits string
		mends func(*tenant)
	}{
		"its claim is gone": {
			func(n *tenant) {
				claim := n.claim()
				claim.Finalizers = nil
				if err := errors.Join(env.Client.Update(t.Context(), claim), env.Client.Delete(t.Context(), claim)); err != nil {
					n.t.Fatal(err)
				}
			},
			"PersistentVolumeClaim data-dev-etcd-0 is gone, and its data goes with Pod dev-etcd-0: delete the pod while the other members serve, and Lodia makes the member anew",
			func(n *tenant) {
				n.after(10 * time.Minute)
				n.passes(2)
				n.drains(0)
			},
		},
		"its PersistentVolume is gone": {
			func(n *tenant) { n.kubelet.LoseVolume(n.claim()) },
			"Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its PersistentVolume is gone",
			func(n *tenant) { n.after(time.Minute) },
		},
		"its Node is silent": {
			func(n *tenant) { n.kubelet.Silence(n.pod().Spec.NodeName) },
			"Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: it is not Ready",
			func(n *tenant) { n.kubelet.Reconnect(n.pod().Spec.NodeName) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenantOfThreeOnDisks(t)
			w := n.writes()
			n.leads(0)
			n.logs("remove Pod dev-etcd-2", func() {
				if pod, claim := n.pod(), n.claim(); claim.Status.Phase != corev1.ClaimBound || !podstatus.Ready(pod) {
					t.Errorf("the third is asked to leave beside member 0 on a claim that is %q and a pod that says %+v", claim.Status.Phase, pod.Status.Conditions)
				}
			})
			c.loses(n)
			n.wants(1)
			held := func(when string) {
				t.Helper()
				n.passes(2)
				if waits := n.waits(); waits != c.waits {
					t.Errorf("%s it waits for %q", when, waits)
				}
			}
			held("at once")
			n.reads = func(obj runtime.Object) error {
				if isNode(obj) || areNodes(obj) {
					return apierrors.NewInternalError(errors.New("the API server is away"))
				}
				return nil
			}
			held("while no Node can be read")
			n.reads = nil
			n.restart()
			held("after a restart")
			c.mends(n)
			n.until("one votes", func() bool { return n.vote(1) })
			w.ends()
			if err := w.lostBy(0); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAShrinkBesideAMemberZeroWhoseNoteCannotBeWrittenGoesOnWithItsNextPod(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	n.leads(0)
	dir := n.kubelet.Volume(n.claim())
	if err := os.Remove(filepath.Join(dir, "member.json")); err != nil {
		t.Fatal(err)
	}
	letsIt := n.holdsBackTheNoteIn(dir)
	n.kubelet.Crash(n.pod().UID)
	n.until("the note is waited for", func() bool { return strings.HasPrefix(n.waits(), unwritten) })

	n.buildsANewerTemplate()
	n.wants(1)
	const waits = "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once Pod dev-etcd-0 is healthy again: its helper cannot write its note: open "
	if sent := n.passes(5); !n.vote(3) || !strings.HasPrefix(n.waits(), waits) {
		t.Errorf("it sends %q, and waits for %q", sent, n.waits())
	}

	n.after(45 * time.Second)
	n.run()
	if _, sent := n.pass(); !slices.Equal(sent, []string{"create eviction of Pod dev-etcd-0"}) {
		t.Errorf("after 45 seconds it sends %q", sent)
	}
	letsIt()
	n.until("one votes", func() bool { return n.vote(1) })
	w.ends()
	if err := w.lostBy(0); err != nil {
		t.Error(err)
	}
}

func (n *tenant) passesWhere(changes func(*tenant)) []string {
	n.t.Helper()
	changed := false
	n.reads = func(obj runtime.Object) error {
		if _, is := obj.(*appsv1.StatefulSet); is && !changed {
			changed = true
			changes(n)
		}
		return nil
	}
	_, sent := n.pass()
	if !changed {
		n.t.Errorf("nothing is read before it sends %q", sent)
	}
	return sent
}

func TestNoPodIsEvictedOnceTheClusterOrTheStatefulSetHasChanged(t *testing.T) {
	t.Parallel()
	for name, changes := range map[string]func(*tenant){
		"another voter has left":       func(n *tenant) { n.removes(1) },
		"another voter is silent":      func(n *tenant) { n.shuts(0) },
		"the StatefulSet wants others": func(n *tenant) { n.wants(1) },
		"another operator deletes a pod": func(n *tenant) {
			set, records := n.set(), n.records()
			before := set.DeepCopy()
			records.Formed.Ends = &etcd.Ending{Name: "dev-etcd-1", Pod: n.podOf(1).UID}
			if err := errors.Join(records.Write(set), env.Client.Patch(n.t.Context(), set, client.MergeFrom(before))); err != nil {
				n.t.Error(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenantOfThree(t)
			n.leads(0)
			n.buildsANewerTemplate()
			n.passes(2)
			n.after(45 * time.Second)
			if sent := n.passesWhere(changes); slices.Contains(sent, "create eviction of Pod dev-etcd-2") {
				t.Errorf("it sends %q", sent)
			}
		})
	}
}

func TestNoPodGoesWithoutTheBudgetOnceTheOthersDoNotSuffice(t *testing.T) {
	t.Parallel()
	for name, changes := range map[string]func(*tenant){
		"another voter has left":  func(n *tenant) { n.removes(1) },
		"another voter is silent": func(n *tenant) { n.shuts(0) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenantOfThree(t)
			n.leads(0)
			n.buildsANewerTemplate()
			n.clock.SetTime(time.Now())
			n.after(52 * time.Minute)
			n.passes(1)
			if ends := n.records().Formed.Ends; ends == nil || ends.Name != "dev-etcd-2" {
				t.Fatalf("eight minutes before the end of its certificates the record names %+v to end", ends)
			}
			if sent := n.passesWhere(changes); slices.Contains(sent, "delete Pod dev-etcd-2") {
				t.Errorf("it sends %q", sent)
			}
		})
	}
}

func TestALeaderThatIsShutToTheOperatorAloneHoldsUpNoLearnerAndIsNamed(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	n.wants(3)
	n.until("two vote and the third is a learner", func() bool {
		formed := n.records().Formed
		return len(formed.Voters) == 2 && len(formed.Joins) == 1 && formed.Joins[0].ID != 0
	})
	named := func(i int) bool {
		return strings.Contains(n.records().Says.Members[i].Says, "no route to host")
	}
	n.leads(1)
	opens := n.shuts(1)
	n.until("the three are on record", func() bool { return named(1) && len(n.records().Formed.Voters) == 3 })
	opens()
	n.until("the three vote", func() bool { return n.vote(3) })

	n.leads(2)
	n.shuts(2)
	n.wants(1)
	n.fails = func(err error) bool { return strings.Contains(err.Error(), "no route to host") }
	n.until("the one that is to hand leadership on is named", func() bool {
		return named(2) && n.waits() == "Pod dev-etcd-2 is not wanted, and leaves the etcd cluster once the others serve"
	})
}

func TestARefusedRemovalDoesNotGiveWayToAnEviction(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	n.leads(0)
	n.wants(1)
	n.until("two are on record", func() bool { return len(n.records().Formed.Voters) == 2 })
	if _, sent := n.pass(); !slices.Equal(sent, []string{"delete PersistentVolumeClaim data-dev-etcd-2"}) {
		t.Fatalf("it sends %q", sent)
	}
	n.buildsANewerTemplate()
	n.run()
	n.untilGone()
	n.after(45 * time.Second)
	n.meetAnew(0, 1)
	have := n.logs("", func() {})
	if _, sent := n.pass(); !slices.Equal(sent, []string{"patch StatefulSet dev-etcd"}) || !have("is refused", "unhealthy cluster") {
		t.Errorf("beside a removal that was refused, %t, it sends %q", have("is refused", "unhealthy cluster"), sent)
	}
}

func TestALearnerThatIsAddedAfterItsGrowthWasCalledOffIsTakenBackAndJoinsAnew(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	n.wants(3)
	n.until("two vote, and the third is to join", func() bool { return len(n.records().Formed.Voters) == 2 })
	n.wants(1)
	n.pass()
	if records := n.records(); len(records.Formed.Joins) != 0 || *n.set().Spec.Replicas != 2 {
		t.Fatalf("after the growth was called off the record has %+v, with %d replicas", records.Formed.Joins, *n.set().Spec.Replicas)
	}
	time.Sleep(longerThanEtcdsHealthInterval)
	if err := n.adds(2); err != nil {
		t.Fatal(err)
	}
	n.wants(3)
	n.until("the three vote", func() bool { return n.vote(3) })
}

func TestInAnIdleClusterARemovalIsFollowedByOneMoreEntry(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	if err := n.adds(1); err != nil {
		t.Fatal(err)
	}
	var before uint64
	n.logs("remove Pod dev-etcd-1", func() { before = n.entries() })
	n.until("the learner is asked to go", func() bool { return before != 0 })
	if entries := n.entries() - before; entries != 2 {
		t.Errorf("the pass that removes a member writes %d entries into etcd's log, want the removal and a list of the alarms", entries)
	}
}

func TestALearnerThatLosesItsPlaceRightBeforeItsPromotionDoesNotVote(t *testing.T) {
	t.Parallel()
	for name, loses := range map[string]func(*tenant){
		"its claim ends":     func(n *tenant) { n.marksTheClaimOf(1) },
		"its pod ends":       func(n *tenant) { n.drains(1) },
		"its Node is silent": func(n *tenant) { n.kubelet.Silence(n.podOf(1).Spec.NodeName) },
		"its pod is gone": func(n *tenant) {
			if err := env.Client.Delete(t.Context(), n.podOf(1), client.GracePeriodSeconds(0)); err != nil {
				n.t.Error(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			n.bears()
			n.wants(3)
			n.until("the second is a learner", func() bool { return n.wordOf(1) != nil })
			lost := false
			n.reads = func(obj runtime.Object) error {
				if read, is := obj.(*corev1.PersistentVolumeClaim); is && read.Name == "data-dev-etcd-1" && !lost {
					lost = true
					loses(n)
				}
				return nil
			}
			have := n.logs("", func() {})
			n.until("the learner has lost its place", func() bool { return lost })
			if have("let Pod dev-etcd-1 vote") {
				t.Error("it is to vote")
			}
		})
	}
}

func TestMembersComeAndGoTheSameWhereTheStatefulSetChangesBeforeEachLookAtIt(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	changed := false
	n.reads = func(obj runtime.Object) error {
		if _, is := obj.(*appsv1.StatefulSet); !is {
			return nil
		}
		if changed = !changed; changed {
			set := n.set()
			before := set.DeepCopy()
			metav1.SetMetaDataAnnotation(&set.ObjectMeta, "example.com/changed", set.ResourceVersion)
			return env.Client.Patch(t.Context(), set, client.MergeFrom(before))
		}
		return nil
	}
	n.sent.Answer = func(request string) error {
		if changed && strings.HasPrefix(request, "delete") {
			t.Errorf("it sends %q by a StatefulSet that has changed since", request)
		}
		return nil
	}
	n.says = func(line string) {
		if changed && (strings.Contains(line, `"change"="add`) || strings.Contains(line, `"change"="remove`)) {
			t.Errorf("it asks by a StatefulSet that has changed since: %s", line)
		}
	}
	n.livesThrough()

	older := n.podOf(2).UID
	n.buildsANewerTemplate()
	n.until("the third that waits to join has a newer pod", func() bool { return older != "" && n.podOf(2).UID != older })
}

func TestAMemberAtNoPodIsNamedAlsoWhereTheListHasItFirst(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	first := func() uint64 {
		list, err := n.lists()
		if err != nil {
			t.Fatal(err)
		}
		return list.Members[0].GetID()
	}
	own, stray := first(), ""
	testenv.Eventually(t, func() error {
		stray = "https://elsewhere-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ":2380"
		return n.ask(0, func(ctx context.Context, etcd *clientv3.Client) error {
			added, err := etcd.MemberAddAsLearner(ctx, []string{stray})
			if err != nil || added.Member.GetID() < own {
				return err
			}
			_, err = etcd.MemberRemove(ctx, added.Member.GetID())
			return errors.Join(errors.New("the stray is listed last"), err)
		})
	})
	n.fails = func(err error) bool { return strings.Contains(err.Error(), "which is no pod of StatefulSet dev-etcd") }
	isNamed := func(stray string) {
		t.Helper()
		if sent := n.passes(2); slices.ContainsFunc(sent, func(request string) bool { return request != "patch StatefulSet dev-etcd" }) {
			t.Errorf("it sends %q", sent)
		}
		if waits := n.waits(); !strings.Contains(waits, "lists a member at "+stray) {
			t.Errorf("it waits for %q", waits)
		}
	}
	isNamed(stray)

	const moved = "https://moved:2380"
	if err := n.ask(0, func(ctx context.Context, etcd *clientv3.Client) error {
		_, err := etcd.MemberUpdate(ctx, own, []string{moved})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	isNamed(moved)
}
