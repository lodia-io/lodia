// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"cmp"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/versions"
)

const (
	// silence is how long a pod of an older template has to answer.
	silence = time.Minute
	// The kubelet can lose a change of the word's file, and looks again a minute later.
	// So a word that the page has not shown for unshown is written again, which changes the pod.
	unshown  = 5 * time.Second
	rewrites = 5
)

// reading is what a pass has read.
type reading struct {
	cp      *lodiav1alpha1.ControlPlane
	set     *appsv1.StatefulSet
	birth   *etcd.Birth
	wanted  int32
	records etcd.Records
	// pod, word and claim are nil where there is none.
	pod   *corev1.Pod
	word  *etcdpage.Word
	claim *corev1.PersistentVolumeClaim
	// page is nil where unpaged says why, and answer where unasked does.
	page    *etcdpage.Page
	unpaged error
	answer  *etcd.Answer
	unasked error
	// fresh is an ID that no word has had.
	fresh string
}

func (r *reading) podName() string { return contract.EtcdPodName(r.cp.Name, 0) }

func (r *reading) claimName() string { return contract.EtcdClaimName(r.cp.Name, 0) }

// cluster is the one that answers, by a status and a read through the quorum.
func (r *reading) cluster() *etcdpage.ID {
	if r.answer == nil || r.answer.NotRead != nil {
		return nil
	}
	return &r.answer.Cluster
}

func (r *reading) says(state etcdpage.State) bool {
	return r.page != nil && r.page.State == state
}

// reckoned is the cluster that a word of the start makes.
func (r *reading) reckoned(word string) etcdpage.ID {
	return etcdpage.Word{ID: word}.Cluster(string(r.cp.UID), etcd.PeerURL(r.cp.Namespace, r.cp.Name, r.podName()))
}

// madeBy is the word of the start that makes the cluster, and empty where none does.
func (r *reading) madeBy(start *etcd.Seeding, cluster etcdpage.ID) string {
	if start == nil {
		return ""
	}
	i := slices.IndexFunc(start.Words, func(word string) bool { return r.reckoned(word) == cluster })
	if i < 0 {
		return ""
	}
	return start.Words[i]
}

// noted says that the helper has written its notes beside the data of the cluster, since its page names the cluster only then.
func (r *reading) noted(cluster etcdpage.ID) bool {
	return r.says(etcdpage.StateRuns) && r.page.Cluster != nil && *r.page.Cluster == cluster
}

// unnoted says that the helper could not write a note, beside an etcd that runs.
func (r *reading) unnoted() bool {
	return r.says(etcdpage.StateRuns) && r.page.Cluster == nil && r.page.Failed != ""
}

// begun is the word of the start that made the data beside which the helper starts nothing, and empty where none did.
func (r *reading) begun(start *etcd.Seeding) string {
	if !r.says(etcdpage.StateFailed) || r.page.Cluster == nil {
		return ""
	}
	return r.madeBy(start, *r.page.Cluster)
}

// tried says that the member has tried the word, with the cluster that would go on record.
func (r *reading) tried(word string) bool {
	return r.says(etcdpage.StateTried) && r.page.Word == word && r.page.Tried != nil && r.page.Tried.Cluster == r.reckoned(word)
}

func (r *reading) shown() bool {
	return r.page.Word == r.word.ID && (!r.word.Go || r.page.State != etcdpage.StateTried)
}

// older says that the pod is not of the newest template, as far as the StatefulSet controller has seen that one.
func (r *reading) older() bool {
	return r.pod != nil && r.set.Status.ObservedGeneration == r.set.Generation &&
		r.pod.Labels[appsv1.ControllerRevisionHashLabelKey] != r.set.Status.UpdateRevision
}

func (r *reading) claimEnds() bool {
	return r.claim != nil && !r.claim.DeletionTimestamp.IsZero()
}

// replaceable is a pod that a newer template is for and whose claim is not marked for deletion, since the data would go with the pod.
// A claim that the cache lacks may be marked, and of one that it has only a live read tells for sure.
func (r *reading) replaceable() bool {
	return r.older() && r.pod.DeletionTimestamp.IsZero() && r.claim != nil && !r.claimEnds()
}

// unanswered says that no cluster answers, or one that the start makes and that the page does not name.
func (r *reading) unanswered() bool {
	cluster := r.cluster()
	return cluster == nil || r.madeBy(r.records.Seeding, *cluster) != "" && !r.noted(*cluster)
}

// late is a pod that had its time to answer.
// The newer template may be what lets the operator in, what lets the notes be written or what ends the start.
func (r *reading) late(m memory, now time.Time) bool {
	return r.replaceable() && now.Sub(m.unanswered) >= silence
}

// memory is since when something has held of one pod, in every pass.
type memory struct {
	pod types.UID
	// unanswered and unshown are zero for what does not hold.
	unanswered, unshown time.Time
	// word is the text that unshown is of.
	word string
}

func (m memory) after(r *reading, now time.Time) memory {
	if r.pod == nil {
		return memory{}
	}
	if m.pod != r.pod.UID {
		m = memory{pod: r.pod.UID}
	}
	since := func(before time.Time, holds bool) time.Time {
		switch {
		case !holds:
			return time.Time{}
		case before.IsZero():
			return now
		default:
			return before
		}
	}
	m.unanswered = since(m.unanswered, r.unanswered())
	if text := r.pod.Annotations[lodiav1alpha1.EtcdStartAnnotation]; m.word != text {
		m.word, m.unshown = text, time.Time{}
	}
	m.unshown = since(m.unshown, r.word != nil && r.page != nil && !r.shown())
	return m
}

type action int

const (
	nothing action = iota
	writeRecords
	writeWord
	takeWordOff
	deletePod
)

// change is the one that a pass makes.
type change struct {
	do action
	// records are all that the StatefulSet is to have, but for what the members say.
	records etcd.Records
	word    etcdpage.Word
}

// choose goes by its arguments alone, and takes the first change that applies.
func choose(r *reading, m memory, now time.Time) change {
	cluster, formed := r.cluster(), r.records.Formed
	switch {
	case cluster == nil:
		return unanswered(r, m, now)
	case formed == nil || formed.Cluster != *cluster:
		return offRecord(r, *cluster, m, now)
	case r.word != nil:
		return change{do: takeWordOff}
	case r.replaceable():
		return change{do: deletePod}
	}
	return change{}
}

// offRecord is for a cluster that answers and is not on record.
func offRecord(r *reading, cluster etcdpage.ID, m memory, now time.Time) change {
	records, from := r.records, etcd.FromFound
	switch start := records.Seeding; {
	case r.unanswered() && r.late(m, now):
		return change{do: deletePod}
	// On a volume that is emptied before the notes hold the word, the word would begin the cluster again.
	case r.unanswered(), r.answer.NotListed != nil:
		return change{}
	case start != nil:
		word := r.madeBy(start, cluster)
		if word == "" {
			return change{}
		}
		from = start.From
		records.Says = &etcd.Says{Started: &etcd.Started{Cluster: cluster, From: start.From, Member: start.Member, Word: word}}
		records.Seeding = nil
	case records.Formed != nil:
		return change{}
	}
	records.Formed = &etcd.Formed{Cluster: cluster, From: from, Voters: r.answer.Voters}
	if minor, ok := versions.Minor(r.answer.Version); ok {
		records.Formed.Minor = minor
	}
	if records.Born == nil {
		records.Born = &cluster
	}
	return change{do: writeRecords, records: records}
}

// unanswered is for a pass in which no cluster answers.
func unanswered(r *reading, m memory, now time.Time) change {
	start := r.records.Seeding
	// A tenant that has lived never begins again by itself, whatever its volume shows.
	lived := r.records.Formed != nil || r.records.Born != nil
	switch {
	case !lived && start == nil && r.birth != nil:
		records := r.records
		records.Seeding = &etcd.Seeding{From: r.birth.From, Member: r.podName(), Words: []string{r.fresh}}
		return change{do: writeRecords, records: records}
	case r.late(m, now):
		return change{do: deletePod}
	case !lived && start != nil:
		return seed(r, *start, m, now)
	case r.word != nil:
		return change{do: takeWordOff}
	}
	return change{}
}

// seed is a step of a start, in which every word goes on record before it goes on the pod, and so does the pod that is told to go.
func seed(r *reading, start etcd.Seeding, m memory, now time.Time) change {
	record := func(start etcd.Seeding) change {
		records := r.records
		records.Seeding = &start
		return change{do: writeRecords, records: records}
	}
	begun, newest := r.begun(&start), start.Words[len(start.Words)-1]
	due := cmp.Or(begun, newest)
	switch carries := r.word != nil && r.word.ID == due; {
	// The pod that was told to go may have begun the word's cluster, of which the volume shows nothing now.
	case start.Go != "" && (r.says(etcdpage.StateNoData) || r.says(etcdpage.StateTried) && start.Go != r.pod.UID):
		start.Words, start.Go = append(slices.Clone(start.Words), r.fresh), ""
		return record(start)
	// An operator that was behind may have put another word on the pod, and beside data the helper obeys only the word that made it.
	case (r.says(etcdpage.StateNoData) || r.says(etcdpage.StateTried) || begun != "") && r.pod.DeletionTimestamp.IsZero() && !carries:
		return change{do: writeWord, word: etcdpage.Word{ID: due, From: start.From}}
	case start.Go == "" && r.tried(newest):
		start.Go = r.pod.UID
		return record(start)
	case carries && !r.word.Go && start.Go == r.pod.UID && r.tried(newest):
		return change{do: writeWord, word: etcdpage.Word{ID: newest, From: start.From, Go: true}}
	case carries && !m.unshown.IsZero() && now.Sub(m.unshown) >= unshown && r.word.Again < rewrites:
		word := *r.word
		word.Again++
		return change{do: writeWord, word: word}
	}
	return change{}
}

// again is when the next pass comes by itself.
func again(r *reading, c change, m memory, now time.Time) time.Duration {
	if c.do != nothing || r.records.Seeding != nil || r.word != nil {
		return time.Second
	}
	if left := silence - now.Sub(m.unanswered); r.replaceable() && left > 0 {
		return left
	}
	return time.Minute
}
