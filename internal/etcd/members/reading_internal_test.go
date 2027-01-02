// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"cmp"
	"errors"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	word1 = "00000000-0000-4000-8000-000000000001"
	word2 = "00000000-0000-4000-8000-000000000002"
	fresh = "00000000-0000-4000-8000-00000000000f"

	other    = etcdpage.ID(0xa5)
	revision = 7
)

var (
	now        = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	errRefused = errors.New("connection refused")
)

func voter(i int) etcdpage.ID { return etcdpage.ID(0xb0 + i) }

func learner(i int) etcdpage.ID { return etcdpage.ID(0xc0 + i) }

func makes(word string) etcdpage.ID { return empty().reckoned(word) }

func empty() *reading {
	r := &reading{
		cp: &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"}},
		set: &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Generation: 3}, Spec: appsv1.StatefulSetSpec{Replicas: new(int32(1))},
			Status: appsv1.StatefulSetStatus{ObservedGeneration: 3, UpdateRevision: "new"},
		},
		birth: &etcd.Birth{From: etcdpage.FromEmpty}, wanted: 1, fresh: fresh,
	}
	for i := range r.members {
		r.members[i].unpaged, r.members[i].unasked = errRefused, errRefused
	}
	r.members[0].claim = claimOf(0)
	return r
}

func claimOf(i int) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{UID: types.UID([]string{"claim-0", "claim-1", "claim-2"}[i]), CreationTimestamp: metav1.NewTime(now.Add(-time.Hour))}}
}

func podOf(i int) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID([]string{"pod-0", "pod-1", "pod-2"}[i]), Labels: map[string]string{"controller-revision-hash": "new"}},
		Spec:       corev1.PodSpec{NodeName: []string{"node-a", "node-b", "node-c"}[i]},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

type state func(*reading)

func with(r *reading, states []state) *reading {
	for _, is := range states {
		is(r)
	}
	r.look()
	return r
}

func one(states ...state) *reading {
	r := empty()
	r.members[0].pod, r.members[0].node = podOf(0), nodeReady
	return with(r, states)
}

func three(states ...state) *reading {
	r := one()
	r.birth, r.wanted, r.set.Spec.Replicas = nil, 3, new(int32(3))
	formed := &etcd.Formed{Cluster: other, From: etcdpage.FromEmpty, Minor: "3.7"}
	var list []etcd.Listed
	for i := range r.members {
		formed.Voters = append(formed.Voters, etcd.Voter{Name: r.podName(i), ID: voter(i)})
		list = append(list, etcd.Listed{ID: voter(i), Name: r.podName(i), PeerURLs: []string{r.peerURL(i)}})
	}
	r.records.Born, r.records.Formed = new(other), formed
	for i := range r.members {
		r.members[i].pod, r.members[i].node, r.members[i].claim, r.members[i].volume = podOf(i), nodeReady, claimOf(i), &corev1.PersistentVolume{}
		marked(i)(r)
		runs(i, voter(i), list)(r)
	}
	return with(r, states)
}

func runs(i int, id etcdpage.ID, list []etcd.Listed) state {
	return func(r *reading) {
		m := &r.members[i]
		m.page, m.unpaged = &etcdpage.Page{State: etcdpage.StateRuns, Cluster: new(other)}, nil
		m.answer, m.unasked = &etcd.Answer{
			Cluster: other, Member: id, Leader: voter(0), Version: "3.7.5", Members: slices.Clone(list), Revision: revision,
			Connected: slices.DeleteFunc([]etcdpage.ID{voter(0), voter(1), voter(2), learner(0), learner(1), learner(2)}, func(other etcdpage.ID) bool { return other == id }),
		}, nil
	}
}

func lists(change func([]etcd.Listed) []etcd.Listed) state {
	return func(r *reading) {
		for i := range r.members {
			if answer := r.members[i].answer; answer != nil && answer.NotRead == nil {
				answer.Members = change(slices.Clone(answer.Members))
			}
		}
	}
}

func strayFirst(r *reading) {
	lists(func(list []etcd.Listed) []etcd.Listed {
		return append([]etcd.Listed{{ID: 1, Name: "x", PeerURLs: []string{"https://elsewhere:2380"}}}, list...)
	})(r)
}

func without(i int) state {
	return func(r *reading) {
		lists(func(list []etcd.Listed) []etcd.Listed {
			return slices.DeleteFunc(list, func(m etcd.Listed) bool { return m.PeerURLs[0] == r.peerURL(i) })
		})(r)
	}
}

func offTheRecord(i int) state {
	return func(r *reading) {
		formed := *r.records.Formed
		formed.Voters = slices.DeleteFunc(slices.Clone(formed.Voters), func(v etcd.Voter) bool { return v.Name == r.podName(i) })
		if formed.Joins = slices.DeleteFunc(slices.Clone(formed.Joins), func(j etcd.Join) bool { return j.Name == r.podName(i) }); len(formed.Joins) == 0 {
			formed.Joins = nil
		}
		r.records.Formed = &formed
	}
}

func onTheRecord(i int, join etcd.Join) state {
	return func(r *reading) {
		offTheRecord(i)(r)
		join.Name = r.podName(i)
		r.records.Formed.Joins = append(r.records.Formed.Joins, join)
		slices.SortFunc(r.records.Formed.Joins, func(a, b etcd.Join) int { return int(a.Name[len(a.Name)-1]) - int(b.Name[len(b.Name)-1]) })
	}
}

func all(states ...state) state {
	return func(r *reading) {
		for _, is := range states {
			is(r)
		}
	}
}

func lacks(i int) state {
	return all(silent(i), without(i), func(r *reading) {
		offTheRecord(i)(r)
		r.members[i].claim.Annotations = nil
		page(i, etcdpage.StateNotListed)(r)
	})
}

func joining(i int) state { return all(lacks(i), onTheRecord(i, etcd.Join{})) }

func added(i int, ago time.Duration) state {
	return all(lacks(i), onTheRecord(i, etcd.Join{ID: learner(i), Added: now.Add(-ago)}), func(r *reading) {
		lists(func(list []etcd.Listed) []etcd.Listed {
			return append(list, etcd.Listed{ID: learner(i), PeerURLs: []string{r.peerURL(i)}, Learner: true})
		})(r)
	})
}

func learning(i int, held int64) state {
	return all(added(i, time.Minute), func(r *reading) {
		lists(func(list []etcd.Listed) []etcd.Listed {
			for j := range list {
				if list[j].ID == learner(i) {
					list[j].Name = r.podName(i)
				}
			}
			return list
		})(r)
		runs(i, learner(i), nil)(r)
		r.members[i].answer.Learner, r.members[i].answer.NotRead = true, rpctypes.ErrGRPCNotSupportedForLearner
		r.members[i].held = held
	})
}

func addedAgo(ago time.Duration) state {
	return onTheRecord(2, etcd.Join{ID: learner(2), Added: now.Add(-ago)})
}

func sends(i int) state {
	return func(r *reading) { r.members[0].answer.Sends = []etcdpage.ID{learner(i)} }
}

func wantsOne(r *reading) { r.wanted = 1 }

func replicas(n int) state { return func(r *reading) { r.set.Spec.Replicas = new(int32(n)) } }

func leads(i int) state {
	return func(r *reading) {
		for j := range r.members {
			if r.members[j].answer != nil {
				r.members[j].answer.Leader = voter(i)
			}
		}
	}
}

func cutOff(i int) state {
	return func(r *reading) {
		for j := range r.members {
			if answer := r.members[j].answer; answer != nil {
				answer.Connected = slices.DeleteFunc(answer.Connected, func(id etcdpage.ID) bool { return j == i || id == voter(i) || id == learner(i) })
			}
		}
	}
}

func armed(member etcdpage.ID) state {
	return func(r *reading) {
		for i := range r.members {
			if r.members[i].answer != nil {
				r.members[i].answer.Alarms = []etcd.Alarm{{Member: member, Type: "NOSPACE"}}
			}
		}
	}
}

func silent(i int) state {
	return func(r *reading) {
		m := &r.members[i]
		m.page, m.unpaged, m.answer, m.unasked, m.held = nil, errRefused, nil, errRefused, 0
	}
}

func stopped(i int, state etcdpage.State) state {
	return func(r *reading) {
		silent(i)(r)
		r.members[i].page, r.members[i].unpaged = &etcdpage.Page{State: state}, nil
	}
}

func page(i int, state etcdpage.State) state {
	return func(r *reading) { r.members[i].page, r.members[i].unpaged = &etcdpage.Page{State: state}, nil }
}

func answersAlone(i int) state {
	return func(r *reading) {
		answer := r.members[i].answer
		if answer == nil {
			return
		}
		answer.NotRead, answer.Members, answer.Revision, answer.Connected = errors.New("timed out"), nil, 0, nil
	}
}

func noPod(i int) state {
	return all(silent(i), func(r *reading) { r.members[i].pod, r.members[i].word = nil, nil })
}

func noClaim(i int) state { return func(r *reading) { r.members[i].claim = nil } }

func marked(i int) state {
	return func(r *reading) { r.members[i].claim.Annotations = map[string]string{"lodia.io/etcd-data": "true"} }
}

func unmarked(i int) state { return func(r *reading) { r.members[i].claim.Annotations = nil } }

func claimIs(i int, old time.Duration) state {
	return func(r *reading) { r.members[i].claim.CreationTimestamp = metav1.NewTime(now.Add(-old)) }
}

func claimGoing(i int) state {
	return func(r *reading) { r.members[i].claim.DeletionTimestamp = new(metav1.NewTime(now)) }
}

func ends(i int) state {
	return func(r *reading) { r.members[i].pod.DeletionTimestamp = new(metav1.NewTime(now)) }
}

func older(i int) state {
	return func(r *reading) { r.members[i].pod.Labels = map[string]string{"controller-revision-hash": "old"} }
}

func unobserved(r *reading) { r.set.Status.ObservedGeneration = 2 }

func carries(i int, w etcdpage.Word) state {
	return func(r *reading) {
		w.From = cmp.Or(w.From, etcdpage.FromEmpty)
		r.members[i].word = &w
		raw, err := etcdpage.WriteWord(w)
		if err != nil {
			panic(err)
		}
		r.members[i].pod.Annotations = map[string]string{"lodia.io/etcd-start": string(raw)}
	}
}

func nextPod(i int) state { return func(r *reading) { r.members[i].pod.UID = "pod-9" } }

func on(i int, node nodeState) state { return func(r *reading) { r.members[i].node = node } }

func isUp(i int) state {
	return func(r *reading) {
		r.members[i].pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "agent"}, {Name: "etcd", Ready: true}}
		r.members[i].node = nodeReady
	}
}

func isDown(i int) state {
	return func(r *reading) {
		r.members[i].pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "agent", Ready: true}, {Name: "etcd"}}
		r.members[i].node = nodeReady
	}
}

func shutOut(r *reading) {
	for i := range r.members {
		all(silent(i), isUp(i))(r)
	}
}

func unplaced(i int, ago time.Duration) state {
	return all(silent(i), func(r *reading) {
		r.members[i].pod.Spec.NodeName, r.members[i].node, r.members[i].pod.CreationTimestamp = "", nodeUnknown, metav1.NewTime(now.Add(-ago))
	})
}

func boundTo(i int, key string, values ...string) state {
	return func(r *reading) {
		r.members[i].volume = &corev1.PersistentVolume{Spec: corev1.PersistentVolumeSpec{NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{}}}}
		orTo(i, key, values...)(r)
	}
}

func orTo(i int, key string, values ...string) state {
	return func(r *reading) {
		to := r.members[i].volume.Spec.NodeAffinity.Required
		to.NodeSelectorTerms = append(to.NodeSelectorTerms, corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: key, Operator: corev1.NodeSelectorOpIn, Values: values}}})
	}
}

func volumeIsGone(i int) state {
	return func(r *reading) { r.members[i].claim.Status.Phase = corev1.ClaimLost }
}

func volumeIsUnread(i int) state { return func(r *reading) { r.members[i].volume = nil } }

func volumeEnds(i int) state {
	return func(r *reading) { r.members[i].volume.DeletionTimestamp = new(metav1.NewTime(now)) }
}

func unready(i int) state { return func(r *reading) { r.members[i].pod.Status.Conditions = nil } }

func spare(i int) state {
	return func(r *reading) {
		r.nodes = []node{{name: "node-d", open: true, labels: map[string]string{"kubernetes.io/hostname": "node-d"}}}
		r.members[i].class = &storagev1.StorageClass{Provisioner: "disk.example.com"}
	}
}

func expires(i int, in time.Duration) state {
	return func(r *reading) { r.members[i].expires = now.Add(in) }
}

func toEnd(i int) state {
	return func(r *reading) {
		formed := *r.records.Formed
		formed.Ends = &etcd.Ending{Name: r.podName(i), Pod: podOf(i).UID}
		r.records.Formed = &formed
	}
}

func quotas(template, pods string) state {
	etcd := func(quota string) corev1.PodSpec {
		return corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd", Command: []string{"lodia-etcd", "--quota-backend-bytes=" + quota}}}}
	}
	return func(r *reading) {
		r.set.Spec.Template.Spec = etcd(template)
		for i := range r.members {
			on := r.members[i].pod.Spec.NodeName
			r.members[i].pod.Spec = etcd(pods)
			r.members[i].pod.Spec.NodeName = on
		}
	}
}

func datastore(reason string) state {
	return func(r *reading) {
		r.cp.Status.Conditions = []metav1.Condition{{Type: "DatastoreReady", Reason: reason}}
	}
}

func spaceExceeded(r *reading) { datastore("SpaceExceeded")(r) }
