// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/members"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testenv"
)

func (n *tenant) wants(members int32) {
	n.t.Helper()
	n.in.Members = members
	n.build()
}

func (n *tenant) ask(i int, call func(context.Context, *clientv3.Client) error) error {
	etcd, err := n.etcd.Connect(n.t.Context(), "dev", n.set(), n.podOf(i))
	if err != nil {
		return err
	}
	defer func() { _ = etcd.Close() }()
	ctx, cancel := context.WithTimeout(n.t.Context(), 5*time.Second)
	defer cancel()
	return call(ctx, etcd)
}

func (n *tenant) lists() (*clientv3.MemberListResponse, error) {
	var list *clientv3.MemberListResponse
	err := n.ask(0, func(ctx context.Context, etcd *clientv3.Client) (err error) {
		list, err = etcd.MemberList(ctx)
		return err
	})
	return list, err
}

func (n *tenant) listed(list *clientv3.MemberListResponse, i int) *etcdserverpb.Member {
	peer := etcd.PeerURL(n.in.ControlPlane.Namespace, "dev", contract.EtcdPodName("dev", i))
	at := slices.IndexFunc(list.Members, func(m *etcdserverpb.Member) bool { return slices.Contains(m.GetPeerURLs(), peer) })
	if at < 0 {
		return nil
	}
	return list.Members[at]
}

func (n *tenant) vote(count int) bool {
	n.t.Helper()
	records := n.records()
	if records.Formed == nil || len(records.Formed.Voters) != count || len(records.Formed.Joins) != 0 || records.Says == nil || len(records.Says.Members) != count || int(*n.set().Spec.Replicas) != count {
		return false
	}
	for i, member := range records.Says.Members {
		pod := n.podOf(i)
		if !member.Votes || !member.Serves || member.Pod != pod.UID || n.wordOf(i) != nil || !n.marked(i) || records.Formed.Voters[i].ID != *member.ID {
			return false
		}
	}
	for i := count; i < etcd.MostMembers; i++ {
		if n.claimOf(i).UID != "" || n.podOf(i).UID != "" {
			return false
		}
	}
	return true
}

func asACluster(set *appsv1.StatefulSet) {
	container := &set.Spec.Template.Spec.Containers[0]
	command := container.Command[slices.Index(container.Command, "--")+1:]
	var initial []string
	for i := range etcd.MostMembers {
		name := contract.EtcdPodName("dev", i)
		initial = append(initial, name+"="+etcd.PeerURL(set.Namespace, "dev", name))
	}
	container.Command = append(slices.Clone(command), "--initial-cluster="+strings.Join(initial, ","), "--initial-cluster-token="+set.Namespace)
	set.Spec.Replicas = new(int32(etcd.MostMembers))
}

func newTenantOfThree(t *testing.T) *tenant {
	t.Helper()
	return newTenantOfThreeWith(t, func(*appsv1.StatefulSet) {})
}

func newTenantOfThreeWith(t *testing.T, change func(*appsv1.StatefulSet)) *tenant {
	t.Helper()
	n := newTenantWith(t, func(set *appsv1.StatefulSet) {
		asACluster(set)
		change(set)
	})
	testenv.EventuallyWithin(t, time.Minute, func() error {
		n.run()
		answer, err := n.members.Etcd.Ask(t.Context(), "dev", n.set(), n.pod())
		if err == nil && (answer.NotRead != nil || slices.ContainsFunc(answer.Members, func(m etcd.Listed) bool { return m.Name == "" })) {
			err = fmt.Errorf("member 0 says %+v", answer)
		}
		return err
	})
	n.change = change
	n.in.Members = etcd.MostMembers
	n.losesTheStatefulSet()
	n.passes(1)
	n.after(time.Minute)
	n.until("the three vote", func() bool { return n.vote(3) })
	return n
}

func (n *tenant) adds(i int) error {
	return n.ask(0, func(ctx context.Context, asked *clientv3.Client) error {
		_, err := asked.MemberAddAsLearner(ctx, []string{etcd.PeerURL(n.in.ControlPlane.Namespace, "dev", contract.EtcdPodName("dev", i))})
		return err
	})
}

func (n *tenant) removes(i int) {
	n.t.Helper()
	testenv.Eventually(n.t, func() error {
		list, err := n.lists()
		if err != nil {
			return err
		}
		return n.ask(0, func(ctx context.Context, etcd *clientv3.Client) error {
			_, err := etcd.MemberRemove(ctx, n.listed(list, i).GetID())
			return err
		})
	})
}

func (n *tenant) putsMany(count int) {
	n.t.Helper()
	if err := n.ask(0, func(ctx context.Context, etcd *clientv3.Client) error {
		var side errgroup.Group
		side.SetLimit(100)
		for key := range count {
			side.Go(func() error {
				_, err := etcd.Put(ctx, fmt.Sprintf("/put/%d", key), "value")
				return err
			})
		}
		return side.Wait()
	}); err != nil {
		n.t.Fatal(err)
	}
}

type writer struct {
	n      *tenant
	cancel context.CancelFunc
	ended  sync.WaitGroup
	mu     sync.Mutex
	acked  []string
}

func (n *tenant) writes() *writer {
	ctx, cancel := context.WithCancel(n.t.Context())
	w := &writer{n: n, cancel: cancel}
	w.ended.Go(func() {
		var etcds [etcd.MostMembers]*clientv3.Client
		defer func() {
			for _, each := range etcds {
				if each != nil {
					_ = each.Close()
				}
			}
		}()
		for key := 0; ctx.Err() == nil; key++ {
			for i := range etcds {
				if etcds[i] == nil {
					pod := n.podOf(i)
					if pod.Status.PodIP == "" {
						continue
					}
					etcd, err := n.etcd.Connect(n.t.Context(), "dev", n.set(), pod)
					if err != nil {
						continue
					}
					etcds[i] = etcd
				}
				call, done := context.WithTimeout(ctx, time.Second)
				name := fmt.Sprintf("/written/%06d", key)
				_, err := etcds[i].Put(call, name, "value")
				done()
				if err == nil {
					w.mu.Lock()
					w.acked = append(w.acked, name)
					w.mu.Unlock()
					break
				}
				_ = etcds[i].Close()
				etcds[i] = nil
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	return w
}

func (w *writer) ends() {
	w.cancel()
	w.ended.Wait()
}

func (w *writer) lostBy(i int, options ...clientv3.OpOption) error {
	w.mu.Lock()
	acked := slices.Clone(w.acked)
	w.mu.Unlock()
	return w.n.ask(i, func(ctx context.Context, etcd *clientv3.Client) error {
		read, err := etcd.Get(ctx, "/written/", append(options, clientv3.WithPrefix(), clientv3.WithKeysOnly())...)
		if err != nil {
			return err
		}
		has := map[string]bool{}
		for _, kv := range read.Kvs {
			has[string(kv.GetKey())] = true
		}
		if lost := slices.DeleteFunc(slices.Clone(acked), func(key string) bool { return has[key] }); len(lost) != 0 || len(acked) < 10 {
			return fmt.Errorf("of %d acknowledged writes it lacks %q", len(acked), lost)
		}
		return nil
	})
}

func TestATenantGrowsToThreeMembersOneLearnerAtATimeAndKeepsEveryWrite(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	w := n.writes()
	n.wants(3)
	learned := map[int]bool{}
	n.until("the three vote", func() bool {
		records := n.records()
		list, err := n.lists()
		if err != nil {
			t.Logf("member 0 gives no list: %v", err)
			return false
		}
		learners := 0
		for i := range etcd.MostMembers {
			name := contract.EtcdPodName("dev", i)
			switch m := n.listed(list, i); {
			case m == nil:
			case !slices.ContainsFunc(records.Formed.Voters, func(v etcd.Voter) bool { return v.Name == name }) &&
				!slices.ContainsFunc(records.Formed.Joins, func(j etcd.Join) bool { return j.Name == name }):
				t.Fatalf("etcd lists %s, and the record has %+v", name, records.Formed)
			case m.GetIsLearner():
				learners++
				learned[i] = true
			case i > 0 && !learned[i]:
				t.Fatalf("%s votes and was no learner", name)
			}
		}
		if learners > 1 {
			t.Fatalf("%d learners are listed", learners)
		}
		if len(records.Formed.Joins) > 0 && n.waits() == "" {
			t.Errorf("while %+v join, it waits for nothing", records.Formed.Joins)
		}
		return n.vote(3)
	})
	w.ends()
	for i := range etcd.MostMembers {
		if err := w.lostBy(i); err != nil {
			t.Errorf("member %d: %v", i, err)
		}
	}
	if sent := n.passes(5); len(sent) != 0 {
		t.Errorf("at rest it sends %q", sent)
	}
}

type glance struct {
	leader           int
	listed, recorded [etcd.MostMembers]bool
	replicas         int32
	claims           [etcd.MostMembers]bool
}

func (n *tenant) glances() (glance, error) {
	n.t.Helper()
	list, err := n.lists()
	if err != nil {
		return glance{}, err
	}
	g := glance{leader: -1, replicas: *n.set().Spec.Replicas}
	answer, err := n.members.Etcd.Ask(n.t.Context(), "dev", n.set(), n.pod())
	if err != nil {
		return glance{}, err
	}
	for i := range etcd.MostMembers {
		m := n.listed(list, i)
		g.listed[i] = m != nil
		if m != nil && etcdpage.ID(m.GetID()) == answer.Leader {
			g.leader = i
		}
		g.recorded[i] = slices.ContainsFunc(n.records().Formed.Voters, func(v etcd.Voter) bool { return v.Name == contract.EtcdPodName("dev", i) })
		claim := n.claimOf(i)
		g.claims[i] = claim.UID != "" && claim.DeletionTimestamp.IsZero()
	}
	return g, nil
}

func (g glance) since(before glance) (events []string) {
	for i := range etcd.MostMembers {
		if before.listed[i] && !g.listed[i] {
			events = append(events, fmt.Sprintf("%d leaves the list", i))
		}
		if before.recorded[i] && !g.recorded[i] {
			events = append(events, fmt.Sprintf("%d leaves the record with %d replicas", i, g.replicas))
		}
		if before.claims[i] && !g.claims[i] {
			events = append(events, fmt.Sprintf("the claim of %d goes", i))
		}
	}
	if g.leader != before.leader {
		events = append(events, fmt.Sprintf("%d leads", g.leader))
	}
	return events
}

func (n *tenant) leads(i int) {
	n.t.Helper()
	testenv.Eventually(n.t, func() error {
		n.run()
		is, err := n.glances()
		if err != nil || is.leader == i {
			return err
		}
		list, err := n.lists()
		if err != nil {
			return err
		}
		return errors.Join(fmt.Errorf("member %d leads", is.leader), n.ask(max(0, is.leader), func(ctx context.Context, etcd *clientv3.Client) error {
			_, err := etcd.MoveLeader(ctx, n.listed(list, i).GetID())
			return err
		}))
	})
}

func TestATenantShrinksToOneMemberInOrderAndKeepsEveryWrite(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	n.leads(2)
	before, err := n.glances()
	if err != nil {
		t.Fatal(err)
	}
	n.wants(1)
	var events []string
	n.until("one votes", func() bool {
		g, err := n.glances()
		if err != nil {
			return false
		}
		events, before = append(events, g.since(before)...), g
		if !before.claims[2] && !slices.Contains(events, "1 is made the leader") {
			n.leads(1)
			events = append(events, "1 is made the leader")
			if before, err = n.glances(); err != nil {
				t.Fatal(err)
			}
		}
		return n.vote(1)
	})
	w.ends()
	want := []string{
		"0 leads", "2 leaves the list", "2 leaves the record with 2 replicas", "the claim of 2 goes", "1 is made the leader",
		"0 leads", "1 leaves the list", "1 leaves the record with 1 replicas", "the claim of 1 goes",
	}
	if !slices.Equal(events, want) {
		t.Errorf("what happened is\n%q, want\n%q", events, want)
	}
	if err := w.lostBy(0); err != nil {
		t.Error(err)
	}
	if err := n.ask(0, func(ctx context.Context, etcd *clientv3.Client) error {
		_, err := etcd.Put(ctx, "alone", "")
		return err
	}); err != nil {
		t.Errorf("the one that stays takes no write: %v", err)
	}
}

func TestAGrowthAfterAShrinkWaitsUntilTheClaimsOfTheFormerMembersAreGone(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	former := []types.UID{n.claimOf(1).UID, n.claimOf(2).UID}
	letsIt := []func(){n.holdsTheClaim(1), n.holdsTheClaim(2)}
	n.wants(1)
	n.until("one is on record and the claims of the others end", func() bool {
		return len(n.records().Formed.Voters) == 1 && *n.set().Spec.Replicas == 1 &&
			!n.claimOf(1).DeletionTimestamp.IsZero() && !n.claimOf(2).DeletionTimestamp.IsZero()
	})
	n.wants(3)
	stays := func(replicas int32) {
		t.Helper()
		n.passes(3)
		if got := *n.set().Spec.Replicas; got != replicas {
			t.Errorf("beside a claim that ends there are %d replicas, want %d", got, replicas)
		}
	}
	stays(1)
	n.members.Client = interceptor.NewClient(n.sent.Writes(env.Client), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, claim := obj.(*corev1.PersistentVolumeClaim); claim && key.Name != "data-dev-etcd-0" {
				return apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	stays(1)
	if waits := n.waits(); waits != "Pod dev-etcd-1 joins the etcd cluster once PersistentVolumeClaim data-dev-etcd-1 of a former member is gone" {
		t.Errorf("it waits for %q", waits)
	}
	n.whileNoClaimCanBeRead(func() { stays(1) })
	n.restart()
	letsIt[0]()
	n.until("the second has a pod", func() bool { return *n.set().Spec.Replicas == 2 })
	stays(2)
	letsIt[1]()
	n.until("the third has a pod", func() bool { return n.podOf(2).UID != "" })
	if n.claimOf(1).UID == former[0] || n.claimOf(2).UID == former[1] {
		t.Error("a member is on the claim of a former one")
	}
}

func (n *tenant) whileNoClaimCanBeRead(do func()) {
	n.reads = func(obj runtime.Object) error {
		if _, claim := obj.(*corev1.PersistentVolumeClaim); claim {
			return apierrors.NewServiceUnavailable("the API server is overloaded")
		}
		return nil
	}
	n.fails = apierrors.IsServiceUnavailable
	do()
	n.reads, n.fails = nil, nil
}

func (n *tenant) losesTheStatefulSet() {
	n.t.Helper()
	var claims []corev1.PersistentVolumeClaim
	for i := range etcd.MostMembers {
		if claim := n.claimOf(i); claim.Name != "" {
			claims = append(claims, *claim)
		}
	}
	n.losesTheStatefulSetToARenderThatSaw(claims)
}

func (n *tenant) losesTheStatefulSetToARenderThatSaw(claims []corev1.PersistentVolumeClaim) {
	n.t.Helper()
	if err := env.Client.Delete(n.t.Context(), n.set()); err != nil {
		n.t.Fatal(err)
	}
	n.in.Claims, n.born, n.formed = claims, "", ""
	n.build()
	for i := range etcd.MostMembers {
		if n.podOf(i).Name != "" {
			n.drains(i)
		}
	}
	n.untilGone()
}

func TestAStatefulSetMadeAnewOverThreeVotersBringsThemBackAfterAMinute(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	testenv.Eventually(t, func() error { return w.lostBy(0) })
	w.ends()
	cluster := n.records().Formed.Cluster
	n.losesTheStatefulSet()
	n.passes(2)
	n.after(time.Minute - 1)
	n.passes(1)
	if replicas := *n.set().Spec.Replicas; replicas != 1 {
		t.Errorf("within the minute there are %d replicas", replicas)
	}
	n.after(1)
	n.passes(1)
	if replicas := *n.set().Spec.Replicas; replicas != 3 {
		t.Errorf("after the minute there are %d replicas", replicas)
	}
	n.until("the three vote", func() bool { return n.vote(3) })
	if formed := n.records().Formed; formed.Cluster != cluster || formed.From != etcd.FromFound {
		t.Errorf("the record says %+v, want the cluster %s as found", formed, cluster)
	}
	if err := w.lostBy(2); err != nil {
		t.Error(err)
	}
}

func TestALateStatefulSetWithABirthBeginsNoClusterBesideTheDataOfTheOneBefore(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		members int
		before  func(*testing.T) *tenant
		lost    func(*tenant)
	}{
		"of one, whose claim has no mark in the cache": {1, func(t *testing.T) *tenant {
			n := newTenant(t)
			n.bears()
			return n
		}, func(n *tenant) {
			claim := n.claim()
			claim.Annotations = nil
			n.members.Client, n.shutOut = &stale{Client: n.members.Client, shows: claim}, true
		}},
		"of three, of which the first has lost its claim": {3, newTenantOfThree, (*tenant).marksTheClaim},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := c.before(t)
			cluster := n.records().Formed.Cluster
			c.lost(n)
			n.losesTheStatefulSetToARenderThatSaw(nil)
			vote := func() bool {
				if start := n.records().Seeding; start != nil {
					t.Fatalf("beside the data of the cluster %s a start is on record: %+v", cluster, start)
				}
				return n.vote(c.members)
			}
			passes := func() { n.passes(2); vote() }
			n.whileNoClaimCanBeRead(passes)
			passes()
			n.shutOut = false
			n.restart()
			n.passes(1)
			n.after(time.Minute)
			n.until("they vote", vote)
			if formed := n.records().Formed; formed.Cluster != cluster || formed.From != etcd.FromFound {
				t.Errorf("the record says %+v, want the cluster %s as found", formed, cluster)
			}
		})
	}
}

func (n *tenant) metrics(i int) (string, error) {
	request, err := http.NewRequestWithContext(n.t.Context(), http.MethodGet, "http://"+net.JoinHostPort(n.podOf(i).Status.PodIP, strconv.Itoa(etcdpage.PortHelper))+"/metrics", http.NoBody)
	if err != nil {
		return "", err
	}
	response, err := (&http.Transport{DialContext: n.kubelet.Dial, DisableKeepAlives: true}).RoundTrip(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err == nil && response.StatusCode != http.StatusOK {
		err = errors.New(response.Status)
	}
	return string(body), err
}

func TestRemovedMembersElectNobodyOnTheirOldDataAndEndOnceTheOneThatStaysRuns(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	testenv.Eventually(t, func() error { return w.lostBy(0) })
	w.ends()
	n.leads(0)
	copies := func(to, from string) {
		t.Helper()
		if err := errors.Join(os.RemoveAll(to), os.CopyFS(to, os.DirFS(from))); err != nil {
			t.Fatal(err)
		}
	}
	beforeItsRemoval := map[int]string{}
	for _, i := range []int{2, 1} {
		n.kubelet.Crash(n.podOf(i).UID)
		beforeItsRemoval[i] = filepath.Join(t.TempDir(), "volume")
		copies(beforeItsRemoval[i], n.kubelet.Volume(n.claimOf(i)))
		if i == 1 {
			n.run()
		}
		n.removes(i)
	}
	n.in.Members = 1
	n.losesTheStatefulSet()
	for i, data := range beforeItsRemoval {
		copies(n.kubelet.Volume(n.claimOf(i)), data)
	}
	n.run()
	n.kubelet.Freeze(n.pod().UID)
	n.passes(1)
	n.after(time.Minute)
	n.passes(1)
	former, looks := []int{1, 2}, 0
	testenv.EventuallyWithin(t, time.Minute, func() error {
		n.run()
		for _, i := range former {
			if answer, err := n.members.Etcd.Ask(t.Context(), "dev", n.set(), n.podOf(i)); err == nil && (answer.Leader != 0 || answer.NotRead == nil || answer.Members != nil) {
				t.Fatalf("the removed member %d answers %+v while the one that stays is away", i, answer)
			}
		}
		metrics, err := n.metrics(1)
		if err != nil {
			return err
		}
		if !strings.Contains(metrics, "\netcd_server_has_leader 0\n") {
			t.Fatalf("the removed member 1 has a leader while the one that stays is away")
		}
		if looks++; looks < 2 {
			return errors.New("the removed member 1 has just begun to run")
		}
		return nil
	})
	n.kubelet.Crash(n.pod().UID)
	testenv.Eventually(t, func() error {
		n.run()
		for _, i := range former {
			page, err := n.members.Etcd.Page(t.Context(), n.podOf(i))
			if err != nil {
				return err
			}
			aside, err := filepath.Glob(filepath.Join(n.kubelet.Volume(n.claimOf(i)), "*.aside", "member"))
			if err != nil || len(aside) != 1 || page.State != etcdpage.StateNotListed {
				return fmt.Errorf("the page of member %d says %+v, and %v is set aside", i, page, aside)
			}
		}
		return nil
	})
	n.until("one votes and the claims of the others are gone", func() bool { return n.vote(1) })
	if err := w.lostBy(0); err != nil {
		t.Error(err)
	}
}

func (n *tenant) notes(seen *[]string, what string, is bool) {
	if is && !slices.Contains(*seen, what) {
		*seen = append(*seen, what)
	}
}

func TestAVoterWithoutItsDataJoinsAgainOnItsClaimAndUnderItsPod(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	pod, claim, was := n.podOf(1).UID, n.claimOf(1).UID, n.records().Formed.Voters[1].ID
	n.kubelet.Crash(pod)
	n.wipes(1)
	testenv.Eventually(t, func() error {
		n.run()
		page, err := n.members.Etcd.Page(t.Context(), n.podOf(1))
		if err == nil && page.State != etcdpage.StateDataLost {
			err = fmt.Errorf("its page says %s", page.State)
		}
		return err
	})
	var seen []string
	n.until("the three vote again", func() bool {
		list, err := n.lists()
		if err != nil {
			return false
		}
		n.notes(&seen, "removed", n.listed(list, 1) == nil)
		n.notes(&seen, "learns", n.listed(list, 1).GetIsLearner())
		return n.vote(3) && n.records().Formed.Voters[1].ID != was
	})
	w.ends()
	if want := []string{"removed", "learns"}; !slices.Equal(seen, want) {
		t.Errorf("the member goes through %q, want %q", seen, want)
	}
	if n.podOf(1).UID != pod || n.claimOf(1).UID != claim {
		t.Errorf("the pod %s stands on the claim %s, want %s on %s", n.podOf(1).UID, n.claimOf(1).UID, pod, claim)
	}
	for i := range etcd.MostMembers {
		if err := w.lostBy(i); err != nil {
			t.Errorf("member %d: %v", i, err)
		}
	}
}

func TestAVoterWhoseClaimEndsIsMadeAnewAndItsAlarmIsDisarmed(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	testenv.Eventually(t, func() error { return w.lostBy(0) })
	pod, claim, was := n.podOf(1).UID, n.claimOf(1).UID, n.records().Formed.Voters[1].ID
	if err := n.ask(1, func(ctx context.Context, etcd *clientv3.Client) error {
		request := &etcdserverpb.AlarmRequest{Action: etcdserverpb.AlarmRequest_ACTIVATE, MemberID: uint64(was), Alarm: etcdserverpb.AlarmType_NOSPACE}
		_, err := etcdserverpb.NewMaintenanceClient(etcd.ActiveConnection()).Alarm(ctx, request)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	n.marksTheClaimOf(1)
	var seen []string
	n.until("the three vote again", func() bool {
		list, err := n.lists()
		if err != nil {
			return false
		}
		n.notes(&seen, "removed", n.listed(list, 1) == nil)
		n.notes(&seen, "off the record", !slices.ContainsFunc(n.records().Formed.Voters, func(v etcd.Voter) bool { return v.ID == was }))
		n.notes(&seen, "its pod ends", n.podOf(1).UID == pod && n.podOf(1).DeletionTimestamp != nil)
		n.notes(&seen, "another pod", n.podOf(1).UID != "" && n.podOf(1).UID != pod)
		return slices.Contains(seen, "another pod") && n.vote(3)
	})
	w.ends()
	if want := []string{"removed", "off the record", "its pod ends", "another pod"}; !slices.Equal(seen, want) || n.claimOf(1).UID == claim {
		t.Errorf("the member goes through %q, want %q, and its claim is %s, was %s", seen, want, n.claimOf(1).UID, claim)
	}
	if alarms := n.records().Says.Alarms; len(alarms) != 0 {
		t.Errorf("the cluster has the alarms %q", alarms)
	}
	n.putsMany(100)
	for i := range etcd.MostMembers {
		if err := w.lostBy(i); err != nil {
			t.Errorf("member %d: %v", i, err)
		}
	}
}

func (n *tenant) readOnly(i int) {
	n.t.Helper()
	if err := os.Chmod(n.kubelet.Volume(n.claimOf(i)), 0o500); err != nil {
		n.t.Fatal(err)
	}
}

func (n *tenant) waitsTenMinutesForItsVolume(i int) {
	n.t.Helper()
	claim, pod := n.claimOf(i), n.podOf(i).UID
	n.until("the page says so", func() bool { return n.records().Says.Members[i].State == etcdpage.StateUnwritable })
	deletions := func(sent []string) []string {
		return slices.DeleteFunc(sent, func(request string) bool { return !strings.HasPrefix(request, "delete") })
	}
	n.clock.SetTime(claim.CreationTimestamp.Add(10*time.Minute - 1))
	if sent := deletions(n.passes(3)); len(sent) != 0 {
		n.t.Errorf("within the ten minutes it sends %q", sent)
	}
	n.after(1)
	sent := deletions(n.until("there is another claim and another pod", func() bool {
		next := n.claimOf(i).UID
		return next != "" && next != claim.UID && n.podOf(i).UID != "" && n.podOf(i).UID != pod
	}))
	if want := []string{"delete PersistentVolumeClaim " + claim.Name, "delete Pod " + contract.EtcdPodName("dev", i)}; !slices.Equal(sent, want) {
		n.t.Errorf("after them it sends %q, want %q", sent, want)
	}
}

func TestAVolumeThatCannotBeWrittenIsReplacedOnceItsClaimIsTenMinutesOld(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.run()
	n.readOnly(0)
	n.waitsTenMinutesForItsVolume(0)
	n.bears()
	n.kubelet.NoImage = n.in.EtcdImage
	n.wants(3)
	n.passes(1)
	n.run()
	n.readOnly(1)
	n.kubelet.NoImage = ""
	n.waitsTenMinutesForItsVolume(1)
	n.until("the member joins", func() bool { return n.wordOf(1) != nil })
}

func TestAVolumeThatHasHeldDataIsLeftToAPersonWhileNobodyAnswers(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	claim := n.claim().UID
	n.kubelet.Crash(n.pod().UID)
	n.wipe()
	n.readOnly(0)
	n.until("a person is awaited", func() bool {
		return strings.Contains(n.waits(), "has held data, and shows nothing now and cannot be written: a person has to look at it")
	})
	n.after(time.Hour)
	if sent := n.passes(3); len(sent) != 0 || n.claim().UID != claim || !n.claim().DeletionTimestamp.IsZero() {
		t.Errorf("it sends %q, and the claim ends at %v", sent, n.claim().DeletionTimestamp)
	}
}

func (n *tenant) joins() *etcd.Join {
	n.t.Helper()
	formed := n.records().Formed
	at := slices.IndexFunc(formed.Joins, func(j etcd.Join) bool { return j.Name == "dev-etcd-1" })
	if at < 0 {
		return nil
	}
	return &formed.Joins[at]
}

func TestALearnerWhoseEtcdCannotStartLeavesAfterTenMinutesAndJoinsInANewerPod(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	n.wants(3)
	n.until("the second is a learner", func() bool { return n.joins() != nil && n.joins().ID != 0 })
	was, pod := n.joins().ID, n.podOf(1).UID
	n.kubelet.NoImage = n.in.EtcdImage
	n.kubelet.Crash(pod)
	n.passes(3)
	n.clock.SetTime(n.joins().Added)
	n.after(10*time.Minute - 1)
	n.passes(3)
	if joins := n.joins(); joins == nil || joins.ID != was {
		t.Fatalf("within the ten minutes the record has %+v", joins)
	}
	n.in.EtcdImage = "registry.example/etcd:mended"
	n.build()
	n.after(2 * time.Second)
	n.until("the member joins in another pod", func() bool { return n.wordOf(1) != nil && n.podOf(1).UID != pod })
	if joins := n.joins(); joins.ID == was {
		t.Errorf("the learner is %s again", was)
	}
}

const entriesThatEtcdLetsAMemberLack = 5000

func TestALearnerThatIsSentTheDatabaseOfAnIdleClusterVotes(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	for range entriesThatEtcdLetsAMemberLack/100 + 1 {
		n.putsMany(100)
	}
	n.wants(3)
	n.until("the second votes", func() bool { return len(n.records().Formed.Voters) == 2 })
	databases, err := filepath.Glob(filepath.Join(n.kubelet.Volume(n.claimOf(1)), "data", "member", "snap", "*.snap"))
	if err != nil || len(databases) == 0 {
		t.Errorf("the learner was sent no database: %v, %v", databases, err)
	}
}

func TestALearnerThatEndsBetweenItsNameAndItsFirstEntryJoinsAnew(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	n.wants(3)
	n.until("the second has its word", func() bool { return n.wordOf(1) != nil })
	was := n.joins().ID
	testenv.EventuallyWithin(t, time.Minute, func() error {
		n.run()
		list, err := n.lists()
		if err == nil && n.listed(list, 1).GetName() == "" {
			err = errors.New("the learner has no name yet")
		}
		return err
	})
	n.kubelet.Crash(n.podOf(1).UID)
	if err := os.RemoveAll(filepath.Join(n.kubelet.Volume(n.claimOf(1)), "data")); err != nil {
		t.Fatal(err)
	}
	have := n.logs("", func() {})
	n.until("the member has the word of another learner", func() bool { return n.wordOf(1) != nil && n.wordOf(1).Source != was.String() })
	if off, removed := have("the word goes off the etcd member"), have(`"change"="remove Pod dev-etcd-1"`); !off || !removed {
		t.Errorf("the word of the learner %s goes off: %t, and it is removed: %t", was, off, removed)
	}
}

func TestAGrowthThatIsCalledOffLeavesNothing(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	for what, is := range map[string]func() bool{
		"the members are on record": func() bool { return n.joins() != nil },
		"a learner has its word":    func() bool { return n.wordOf(1) != nil },
	} {
		n.wants(3)
		n.until(what, is)
		n.wants(1)
		n.until("one votes", func() bool { return n.vote(1) })
	}
}

func (n *tenant) logs(change string, do func()) (have func(parts ...string) bool) {
	var lines []string
	once := sync.OnceFunc(do)
	n.says = func(line string) {
		lines = append(lines, line)
		if strings.Contains(line, `"change"="`+change) {
			once()
		}
	}
	return func(parts ...string) bool {
		return slices.ContainsFunc(lines, func(line string) bool {
			return !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(line, part) })
		})
	}
}

func TestAnAddAndAPromotionThatEtcdRefusesAreMadeInALaterPass(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	have := n.logs("add Pod dev-etcd-1 as a learner", func() {
		if err := n.adds(2); err != nil {
			t.Error(err)
		}
	})
	n.wants(3)
	n.until("a second learner is refused", func() bool { return have("is refused", "too many learner members in cluster") })
	have = n.logs("let Pod dev-etcd-2 vote", func() {
		n.kubelet.Cut("dev-etcd-0", "dev-etcd-2")
		n.kubelet.Cut("dev-etcd-2", "dev-etcd-0")
		n.putsMany(100)
	})
	n.until("a learner that is behind is refused", func() bool {
		return have("is refused", "can only promote a learner member which is in sync with leader")
	})
	have = n.logs("", func() {})
	n.passes(3)
	if have("let Pod dev-etcd-2 vote") {
		t.Error("a learner that holds less than the quorum is to vote")
	}
	n.kubelet.Mend("dev-etcd-0", "dev-etcd-2")
	n.kubelet.Mend("dev-etcd-2", "dev-etcd-0")
	n.until("the learner votes and the other is one", func() bool {
		return len(n.records().Formed.Voters) == 2 && n.joins() != nil && n.joins().ID != 0
	})
}

func (n *tenant) meetAnew(a, b int) {
	n.t.Helper()
	id := func(i int) string {
		voters := n.records().Formed.Voters
		return strconv.FormatUint(uint64(voters[slices.IndexFunc(voters, func(v etcd.Voter) bool { return v.Name == contract.EtcdPodName("dev", i) })].ID), 16)
	}
	connected := func(is int) {
		testenv.Eventually(n.t, func() error {
			for _, of := range [][2]int{{a, b}, {b, a}} {
				metrics, err := n.metrics(of[0])
				if err != nil {
					return err
				}
				if !strings.Contains(metrics, fmt.Sprintf("etcd_network_active_peers{Local=%q,Remote=%q} %d\n", id(of[0]), id(of[1]), is)) {
					return fmt.Errorf("the connections of member %d to member %d are not %d", of[0], of[1], is)
				}
			}
			return nil
		})
	}
	from, to := contract.EtcdPodName("dev", a), contract.EtcdPodName("dev", b)
	n.kubelet.Cut(from, to)
	n.kubelet.Cut(to, from)
	connected(0)
	n.kubelet.Mend(from, to)
	n.kubelet.Mend(to, from)
	connected(1)
}

const longerThanEtcdsHealthInterval = 6 * time.Second

func TestWhatAVoterRefusesThatMissesItsPeersIsAskedOfAnotherAndInALaterPass(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	connected := func(to int) func() bool {
		return func() bool {
			answer, err := n.members.Etcd.Ask(t.Context(), "dev", n.set(), n.pod())
			return err == nil && len(answer.Connected) == to
		}
	}
	time.Sleep(longerThanEtcdsHealthInterval)
	n.kubelet.Cut("dev-etcd-0", "dev-etcd-1")
	n.kubelet.Cut("dev-etcd-0", "dev-etcd-2")
	n.until("member 0 is connected to nobody", connected(0))
	n.kubelet.Mend("dev-etcd-0", "dev-etcd-1")
	n.kubelet.Mend("dev-etcd-0", "dev-etcd-2")
	n.until("member 0 is connected to both", connected(2))
	have := n.logs("", func() {})
	n.marksTheClaimOf(2)
	n.until("the third is removed", func() bool {
		list, err := n.lists()
		return err == nil && n.listed(list, 2) == nil
	})
	const removes, adds = `"change"="remove Pod dev-etcd-2"`, `"change"="add Pod dev-etcd-2 as a learner"`
	if !have(`"pod"="dev-etcd-0"`, removes) || !have(`"pod"="dev-etcd-1"`, removes) {
		t.Errorf("the removal was asked of member 0: %t, and of member 1: %t", have(`"pod"="dev-etcd-0"`, removes), have(`"pod"="dev-etcd-1"`, removes))
	}
	have = n.logs("add Pod dev-etcd-2 as a learner", func() { n.meetAnew(0, 1) })
	n.until("the third is a learner", func() bool {
		list, err := n.lists()
		return err == nil && n.listed(list, 2).GetIsLearner()
	})
	if !have(`"pod"="dev-etcd-0"`, adds) || !have(`"pod"="dev-etcd-1"`, adds) || !have("is refused", "unhealthy cluster") {
		t.Errorf("beside two voters that have just met the add was asked of member 0: %t, and of member 1: %t, and refused: %t",
			have(`"pod"="dev-etcd-0"`, adds), have(`"pod"="dev-etcd-1"`, adds), have("is refused", "unhealthy cluster"))
	}
}

func TestAVoterThatDiesBeforeTheRemovalOfAnotherCostsNoWrite(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	testenv.Eventually(t, func() error { return w.lostBy(0) })
	n.leads(0)
	time.Sleep(longerThanEtcdsHealthInterval)
	died := false
	n.fails = func(error) bool { return died }
	n.logs("remove Pod dev-etcd-2", func() {
		w.ends()
		n.kubelet.Freeze(n.podOf(1).UID)
		died = true
	})
	n.marksTheClaimOf(2)
	n.until("the third is asked to go", func() bool { return died })
	if err := w.lostBy(0, clientv3.WithSerializable()); err != nil {
		t.Errorf("alone: %v", err)
	}
	if answer, err := n.members.Etcd.Ask(t.Context(), "dev", n.set(), n.pod()); err != nil || answer.NotRead == nil {
		t.Errorf("alone of the two that stay it answers %+v, %v", answer, err)
	}
	n.kubelet.Crash(n.podOf(1).UID)
	n.until("the three vote again", func() bool { return n.vote(3) })
	for i := range etcd.MostMembers {
		if err := w.lostBy(i); err != nil {
			t.Errorf("member %d: %v", i, err)
		}
	}
}

func (n *tenant) livesThrough() {
	n.t.Helper()
	w := n.writes()
	claim := n.claimOf(2).UID
	n.marksTheClaimOf(2)
	n.until("the three vote again", func() bool { return n.vote(3) && n.claimOf(2).UID != claim })
	if err := w.lostBy(2); err != nil {
		n.t.Error(err)
	}
	n.wants(1)
	n.until("one votes", func() bool { return n.vote(1) })
	w.ends()
	if err := w.lostBy(0); err != nil {
		n.t.Error(err)
	}
	n.wants(3)
	n.until("the next learner has its word", func() bool { return n.wordOf(1) != nil })
}

func TestMembersComeAndGoTheSameUnderAControllerThatEndsAfterEachWrite(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	n.ends = true
	n.livesThrough()
}

func (n *tenant) failsEachRequestFirst() {
	failed := map[string]bool{}
	n.sent.Answer = func(request string) error {
		if failed[request] {
			delete(failed, request)
			return nil
		}
		failed[request] = true
		if strings.HasPrefix(request, "patch") {
			return apierrors.NewConflict(schema.GroupResource{}, "dev-etcd", errors.New("the object has been modified"))
		}
		return apierrors.NewInternalError(errors.New("the API server is away"))
	}
	n.fails = func(err error) bool { return strings.Contains(err.Error(), "the API server is away") }
}

func TestMembersComeAndGoTheSameWhenEachRequestFirstFails(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	n.failsEachRequestFirst()
	n.livesThrough()
}

type lagging struct {
	client.Client
	last map[string]client.Object
}

func (l *lagging) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	now := obj.DeepCopyObject().(client.Object)
	err := l.Client.Get(ctx, key, now, opts...)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	name := fmt.Sprintf("%T %s", obj, key)
	before, seen := l.last[name]
	l.last[name] = nil
	if err == nil {
		l.last[name] = now
	}
	if !seen {
		before = l.last[name]
	}
	if before == nil {
		return apierrors.NewNotFound(schema.GroupResource{}, key.Name)
	}
	reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(before).Elem())
	return nil
}

func (n *tenant) besideAnother() (ends func()) {
	t := n.t
	second := &members.Reconciler{
		Client: &lagging{Client: env.Client, last: map[string]client.Object{}}, Reader: env.Client, Clock: n.clock, Etcd: n.members.Etcd,
	}
	ctx, cancel := context.WithCancel(t.Context())
	var ended sync.WaitGroup
	ended.Go(func() {
		for ctx.Err() == nil {
			if _, err := second.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)}); err != nil && ctx.Err() == nil {
				t.Logf("a pass of the second controller ends with %v", err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	ended.Go(func() {
		for ctx.Err() == nil {
			claims := [etcd.MostMembers]*corev1.PersistentVolumeClaim{}
			for i := range claims {
				claims[i] = n.claimOf(i)
			}
			list, err := n.lists()
			if err != nil {
				continue
			}
			learners := 0
			for i, claim := range claims {
				m := n.listed(list, i)
				if m.GetIsLearner() {
					learners++
				} else if m != nil && claim.UID != "" && !claim.DeletionTimestamp.IsZero() {
					t.Errorf("the claim of the voter %d ends", i)
				}
			}
			if learners > 1 {
				t.Errorf("%d learners are listed", learners)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	n.fails = func(err error) bool {
		t.Logf("a pass of the first controller ends with %v", err)
		return true
	}
	return func() {
		cancel()
		ended.Wait()
	}
}

func TestTwoControllersTakeOneLearnerAtATimeAndNoClaimOfAVoter(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	ends := n.besideAnother()
	w := n.writes()
	n.wants(3)
	n.until("the three vote", func() bool { return n.vote(3) })
	n.wants(1)
	n.until("one votes", func() bool { return n.vote(1) })
	ends()
	w.ends()
	if err := w.lostBy(0); err != nil {
		t.Error(err)
	}
}

func TestThreePodsOfAnOlderTemplateAreEvictedOneByOneTheLeadersLast(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	w := n.writes()
	n.leads(1)
	n.buildsANewerTemplate()
	var evicted []string
	passes := func(count int) {
		t.Helper()
		for _, request := range n.passes(count) {
			if pod, is := strings.CutPrefix(request, "create eviction of Pod dev-etcd-"); is {
				evicted = append(evicted, pod)
			}
		}
	}
	for _, want := range []string{"2", "0", "1"} {
		n.untilGone()
		n.until("the three serve", func() bool {
			return n.vote(3) && !slices.ContainsFunc(n.records().Says.Members, func(m etcd.MemberSays) bool { return !m.Serves })
		})
		passes(2)
		n.after(45*time.Second - 1)
		before := slices.Clone(evicted)
		passes(2)
		if !slices.Equal(evicted, before) {
			t.Fatalf("within 45 s of the last it evicts %q", evicted)
		}
		if want == "1" {
			n.leads(1)
		}
		n.after(1)
		passes(1)
		if before = append(before, want); !slices.Equal(evicted, before) {
			t.Fatalf("it evicts %q, want %q, and waits for %q", evicted, before, n.waits())
		}
	}
	newest := n.set().Status.UpdateRevision
	n.until("the three are of the newest template", func() bool {
		return n.vote(3) && !slices.ContainsFunc(n.records().Says.Members, func(m etcd.MemberSays) bool { return m.Revision != newest })
	})
	w.ends()
	for i := range etcd.MostMembers {
		if err := w.lostBy(i); err != nil {
			t.Errorf("member %d: %v", i, err)
		}
	}
}
