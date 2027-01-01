// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

func noBirth(r *reading) { r.birth = nil }

func born(r *reading) { r.records.Born = new(makes(word1)) }

func formed(r *reading) {
	born(r)
	r.records.Formed = &etcd.Formed{Cluster: other, From: etcdpage.FromEmpty, Minor: "3.7", Voters: []etcd.Voter{{Name: "dev-etcd-0", ID: voter(0)}}}
}

func noRecord(r *reading) { r.records = etcd.Records{} }

func start(to string, words ...string) state {
	return func(r *reading) {
		r.records.Seeding = &etcd.Seeding{From: etcdpage.FromEmpty, Member: "dev-etcd-0", Words: words}
		if to != "" {
			r.records.Seeding.Go = r.members[0].pod.UID
			if to != "this pod" {
				r.records.Seeding.Go = "pod-9"
			}
		}
	}
}

func word(w etcdpage.Word) state { return carries(0, w) }

func shows(state etcdpage.State, word string) state {
	return func(r *reading) {
		page(0, state)(r)
		r.members[0].page.Word = word
		if state == etcdpage.StateTried {
			r.members[0].page.Tried = &etcdpage.Trial{Cluster: makes(word)}
		}
	}
}

func answers(cluster etcdpage.ID) state {
	return func(r *reading) {
		runs(0, voter(0), []etcd.Listed{{ID: voter(0), Name: "dev-etcd-0", PeerURLs: []string{r.peerURL(0)}}})(r)
		r.members[0].page.Cluster, r.members[0].answer.Cluster = &cluster, cluster
		marked(0)(r)
	}
}

func startsNothing(word string, beside etcdpage.ID) state {
	return func(r *reading) {
		shows(etcdpage.StateFailed, word)(r)
		r.members[0].page.Cluster = &beside
	}
}

func noPage(r *reading) { r.members[0].page, r.members[0].unpaged = nil, errRefused }

func unnamed(r *reading) { r.members[0].page.Cluster = nil }

func unnoted(r *reading) {
	r.members[0].page.Cluster, r.members[0].page.Failed = nil, "no space left on device"
}

func since(ago time.Duration) memory {
	at := now.Add(-ago)
	m := memory{unanswered: at, refused: at}
	for i := range m.members {
		m.members[i] = remembered{seen: at, unshown: at, served: at, alone: at, fed: at}
		for j := range m.apart[i] {
			m.apart[i][j] = at
		}
	}
	return m
}

func (m memory) of(r *reading) memory {
	for i, read := range r.members {
		if read.pod != nil {
			m.members[i].pod, m.members[i].word = read.pod.UID, read.pod.Annotations["lodia.io/etcd-start"]
		}
	}
	return m.after(r, now)
}

func changes(steps []step) []step {
	steps = slices.DeleteFunc(slices.Clone(steps), func(s step) bool { return s.do == wait })
	for i := range steps {
		steps[i].waits = ""
	}
	return steps
}

func makeIt(r *reading, s step) {
	switch s.do {
	case writeRecords:
		r.records = s.records
		replicas(s.replicas)(r)
	case join:
		var n int
		r.records, n = r.recordsWith(s.joining)
		replicas(n)(r)
	case writeWord:
		carries(s.of, s.word)(r)
	case takeWordOff:
		r.members[s.of].word, r.members[s.of].pod.Annotations = nil, nil
	case addLearner:
		records := r.records
		added(s.of, 0)(r)
		r.records = records
	case promote:
		lists(func(list []etcd.Listed) []etcd.Listed {
			for i := range list {
				if list[i].ID == learner(s.of) {
					list[i].Learner = false
				}
			}
			return list
		})(r)
		runs(s.of, learner(s.of), r.members[0].answer.Members)(r)
	case remove:
		without(s.of)(r)
		answersAlone(s.of)(r)
	case moveLeader:
		leads(s.to)(r)
	case disarm:
		for i := range r.members {
			r.members[i].answer.Alarms = nil
		}
	case evictPod, replacePod, deletePod:
		ends(s.of)(r)
	case markClaim:
		marked(s.of)(r)
	case deleteClaim:
		claimGoing(s.of)(r)
	case wait:
	}
	r.look()
}

func off(i int) step { return step{do: takeWordOff, of: i} }

func put(i int, w etcdpage.Word) step {
	if w.From == "" {
		w.From = etcdpage.FromEmpty
	}
	return step{do: writeWord, of: i, word: w}
}

func seeds(to string, words ...string) step {
	return step{do: writeRecords, records: one(start(to, words...)).records, replicas: 1}
}

func forms(from etcdpage.From, word string, cluster, born etcdpage.ID) step {
	s := step{do: writeRecords, replicas: 1, records: etcd.Records{
		Born:   &born,
		Formed: &etcd.Formed{Cluster: cluster, From: from, Minor: "3.7", Voters: []etcd.Voter{{Name: "dev-etcd-0", ID: voter(0)}}},
	}}
	if word != "" {
		s.records.Says = &etcd.Says{Started: &etcd.Started{Cluster: cluster, From: from, Member: "dev-etcd-0", Word: word}}
	}
	return s
}

func records(replicas int, states ...state) step {
	return step{do: writeRecords, records: three(states...).records, replicas: replicas}
}

var (
	evict0  = step{do: evictPod}
	replace = step{do: replacePod}
	none    = step{}
	goes    = etcdpage.Word{ID: word1, Go: true}
)

func differs(want, got []step) string {
	return cmp.Diff(want, got, cmp.AllowUnexported(step{}), cmpopts.EquateEmpty())
}

func TestEachRowMakesItsChangeAndThenTheNext(t *testing.T) {
	type row struct {
		name  string
		read  *reading
		after memory
		want  step
		then  step
	}
	joinsBy := func(i int) etcdpage.Word {
		return etcdpage.Word{ID: fresh, From: etcdpage.FromCluster, Source: learner(i).String()}
	}
	mended := func(i int) step { return step{do: addLearner, of: i, ask: []int{0, 1}} }
	rows := []row{
		{"a voter's pod carries a word", three(carries(1, joinsBy(1))), memory{}, off(1), none},
		{"the pod of a learner that runs carries its word", three(learning(2, 0), marked(2), carries(2, joinsBy(2))), memory{}, off(2), none},
		{"a pod carries the word of a learner that is gone", three(added(2, 0), carries(2, joinsBy(1))), memory{}, off(2), put(2, joinsBy(2))},
		{"a member without a place carries a word", three(joining(2), carries(2, joinsBy(2))), memory{}, off(2), mended(2)},

		{"a learner votes", three(onTheRecord(2, etcd.Join{ID: voter(2), Added: now})), memory{}, records(3), none},
		{"a learner is listed without its ID on record", three(added(2, 0), onTheRecord(2, etcd.Join{})), memory{}, records(3, added(2, 0)), put(2, joinsBy(2))},
		{"another learner than the one on record is listed", three(added(2, 0), onTheRecord(2, etcd.Join{ID: voter(2), Added: now.Add(-time.Hour)})), memory{}, records(3, added(2, 0)), put(2, joinsBy(2))},
		{"a learner on record is not listed any more", three(joining(2), onTheRecord(2, etcd.Join{ID: learner(2), Added: now})), memory{}, records(3, joining(2)), mended(2)},
		{"a voter on record is not listed any more", three(without(2), answersAlone(2)), memory{}, records(3, lacks(2)), step{do: join, joining: []int{2}}},
		{"a member that is not wanted is on record and not listed", three(wantsOne, lacks(1), joining(2)), memory{}, records(1, lacks(1), lacks(2)), step{do: deleteClaim, of: 1}},
		{"a member that is not wanted has joined and is listed", three(wantsOne, lacks(1), added(2, 0), onTheRecord(2, etcd.Join{})), memory{}, records(3, lacks(1), added(2, 0)), step{do: remove, of: 2, ask: []int{0}}},
		{"the claim of a member that is to join ends", three(joining(2), claimGoing(2)), memory{}, records(3, lacks(2)), step{do: deletePod, of: 2}},
		{"the claim of a member that is to join cannot be written", three(joining(2), stopped(2, etcdpage.StateUnwritable)), memory{}, records(3, lacks(2)), step{do: deleteClaim, of: 2}},
		{"no member needs the last pod", three(wantsOne, lacks(1), lacks(2)), memory{}, records(1, lacks(1), lacks(2)), step{do: deleteClaim, of: 1}},

		{"a member that is not listed has an alarm", three(armed(learner(2))), memory{}, step{do: disarm, alarm: etcd.Alarm{Member: learner(2), Type: "NOSPACE"}, ask: []int{0, 1, 2}}, none},
		{"a claim of a removed member lies beyond the last pod", three(wantsOne, replicas(1), lacks(1), noPod(1), lacks(2), noPod(2), noClaim(2)), memory{}, step{do: deleteClaim, of: 1}, none},
		{"a pod of a removed member stands on a claim that ends", three(lacks(2), claimGoing(2)), memory{}, step{do: deletePod, of: 2}, none},

		{"a follower is not wanted", three(wantsOne), memory{}, step{do: remove, of: 2, ask: []int{0}}, records(2, wantsOne, lacks(2))},
		{"the last member that is not wanted leads", three(wantsOne, replicas(2), lacks(2), noPod(2), noClaim(2), leads(1)), memory{}, step{do: moveLeader, of: 1, ask: []int{1}}, step{do: remove, of: 1, ask: []int{0}}},
		{"a learner is not wanted beside a voter that is not", three(wantsOne, learning(1, 0)), memory{}, step{do: remove, of: 1, ask: []int{0}}, records(3, wantsOne, lacks(1))},
		{"of two that are not wanted member 0 has lost one", three(wantsOne, cutOff(1)), memory{}, step{do: remove, of: 1, ask: []int{0}}, records(3, wantsOne, lacks(1))},

		{"a learner that has never run has no word", three(added(2, 0)), memory{}, put(2, joinsBy(2)), none},
		{"the page has not shown a learner's word for five seconds", three(added(2, 0), carries(2, etcdpage.Word{ID: word1, From: etcdpage.FromCluster, Source: learner(2).String(), Again: 4})), since(5 * time.Second), put(2, etcdpage.Word{ID: word1, From: etcdpage.FromCluster, Source: learner(2).String(), Again: 5}), none},
		{"the claim of a voter has no mark", three(unmarked(1)), memory{}, step{do: markClaim, of: 1}, none},
		{"the claim of the only voter has no mark", one(formed, answers(other), unmarked(0)), memory{}, step{do: markClaim}, none},
		{"the claim of a learner has no mark", three(learning(2, revision)), memory{}, step{do: markClaim, of: 2}, step{do: promote, of: 2, ask: []int{0, 1}}},
		{"a learner holds all", three(learning(2, revision), marked(2)), memory{}, step{do: promote, of: 2, ask: []int{0, 1}}, records(3, onTheRecord(2, etcd.Join{}), func(r *reading) {
			offTheRecord(2)(r)
			r.records.Formed.Voters = append(r.records.Formed.Voters, etcd.Voter{Name: "dev-etcd-2", ID: learner(2)})
		})},
		{"a member without a place has a pod of an older template", three(joining(2), older(2)), memory{}, step{do: replacePod, of: 2}, none},
		{"two members are missing", three(lacks(1), noPod(1), noClaim(1), lacks(2), noPod(2), noClaim(2), replicas(1)), memory{}, step{do: join, joining: []int{1, 2}}, none},
		{"two members are missing, and the claim of the second is still there", three(lacks(1), noPod(1), noClaim(1), lacks(2), noPod(2), replicas(1)), memory{}, step{do: deleteClaim, of: 2}, step{do: join, joining: []int{1}}},
		{"a member on record says that it is not listed", three(joining(2)), memory{}, mended(2), records(3, added(2, 0))},

		{"the only voter has a pod of an older template", one(formed, answers(other), older(0)), memory{}, evict0, none},
		{"a follower has a pod of an older template", three(older(1)), since(45 * time.Second), step{do: evictPod, of: 1}, none},
		{"every pod is of an older template", three(older(0), older(1), older(2)), since(45 * time.Second), step{do: evictPod, of: 2}, none},
		{"the leader and the first have pods of an older template", three(older(0), older(2), leads(2)), since(45 * time.Second), evict0, none},
		{"the leader alone has a pod of an older template", three(older(0)), since(45 * time.Second), evict0, none},
		{"nothing differs", three(), memory{}, none, none},

		{"the cluster on record answers, and the pod carries a word", one(formed, answers(other), word(goes)), memory{}, off(0), none},
		{"the cluster on record answers", one(formed, answers(other)), memory{}, none, none},

		{"the cluster of the start answers", one(start("this pod", word1), answers(makes(word1)), word(goes)), memory{}, forms("empty", word1, makes(word1), makes(word1)), off(0)},
		{"the cluster of an earlier word of the start answers", one(start("", word1, word2), answers(makes(word1))), memory{}, forms("empty", word1, makes(word1), makes(word1)), none},
		{"the cluster of the start answers beside a word that does not hold", one(start("", word1), answers(makes(word1)), func(r *reading) { r.members[0].page.Failed = "the volume holds data" }), memory{}, forms("empty", word1, makes(word1), makes(word1)), none},
		{"a cluster answers and nothing is on record", one(noBirth, answers(other)), memory{}, forms("found", "", other, other), none},
		{"a cluster answers and only the first one is on record", one(born, answers(other)), memory{}, forms("found", "", other, makes(word1)), none},
		{"a cluster of three answers and nothing is on record", three(noRecord, replicas(2)), memory{}, records(3, func(r *reading) { r.records.Formed.From = "found" }), none},
		{"a cluster with a learner answers and nothing is on record", three(learning(2, 0), noRecord), memory{}, records(3, added(2, 0), func(r *reading) { r.records.Formed.From = "found" }), step{do: markClaim, of: 2}},
		{"another cluster than the one on record answers", one(formed, answers(makes(word1))), memory{}, none, none},
		{"a cluster answers that no word of the start makes", one(start("this pod", word1), answers(other)), memory{}, none, none},

		{"the page of a pod of an older template has not named the cluster of the start for a minute", one(start("this pod", word1), answers(makes(word1)), unnamed, older(0)), since(time.Minute), replace, none},
		{"a pod of an older template has not written the note of the start's cluster for a minute", one(start("this pod", word1), answers(makes(word1)), unnoted, older(0)), since(time.Minute), replace, none},
		{"the page of a pod of an older template has not answered beside the cluster of the start for a minute", one(start("this pod", word1), answers(makes(word1)), noPage, older(0)), since(time.Minute), replace, none},

		{"a birth has no start yet", empty(), memory{}, seeds("", fresh), none},
		{"nobody has answered from a pod of an older template for a minute", one(formed, older(0)), since(time.Minute), replace, none},
		{"an etcd of an older template has answered for itself alone for a minute", one(formed, answers(other), answersAlone(0), older(0)), since(time.Minute), replace, none},
		{"nobody has answered from a pod of an older template for a minute under a start", one(start("", word1), older(0)), since(time.Minute), replace, none},
		{"only the page of a pod of an older template has answered for a minute under a start", one(start("this pod", word1), older(0), shows(etcdpage.StateForeign, "")), since(time.Minute), replace, none},
		{"the volume of the pod that was told to go shows nothing", one(start("this pod", word1), shows(etcdpage.StateNoData, word1), word(goes)), memory{}, seeds("", word1, fresh), put(0, etcdpage.Word{ID: fresh})},
		{"the volume shows nothing under the successor of the pod that was told to go", one(start("another", word1), shows(etcdpage.StateNoData, "")), memory{}, seeds("", word1, fresh), put(0, etcdpage.Word{ID: fresh})},
		{"the successor of the pod that was told to go has tried the word", one(start("another", word1), shows(etcdpage.StateTried, word1), word(etcdpage.Word{ID: word1})), memory{}, seeds("", word1, fresh), put(0, etcdpage.Word{ID: fresh})},
		{"the pod has no word of the start", one(start("", word1), shows(etcdpage.StateNoData, "")), memory{}, put(0, etcdpage.Word{ID: word1}), none},
		{"the pod has an older word of the start", one(start("", word1, word2), shows(etcdpage.StateNoData, word1), word(goes)), memory{}, put(0, etcdpage.Word{ID: word2}), none},
		{"the pod has tried an older word of the start", one(start("", word1, word2), shows(etcdpage.StateTried, word1), word(etcdpage.Word{ID: word1})), memory{}, put(0, etcdpage.Word{ID: word2}), none},
		{"the pod that was told to go has tried an older word", one(start("this pod", word1, word2), shows(etcdpage.StateTried, word1), word(etcdpage.Word{ID: word1})), memory{}, put(0, etcdpage.Word{ID: word2}), none},
		{"an older word of the start lies beside the data of the newest", one(start("", word1, word2), startsNothing(word1, makes(word2)), word(etcdpage.Word{ID: word1})), memory{}, put(0, etcdpage.Word{ID: word2}), none},
		{"an older word lies beside the data of the newest on the pod that was told to go", one(start("this pod", word1, word2), startsNothing(word1, makes(word2)), word(etcdpage.Word{ID: word1})), memory{}, put(0, etcdpage.Word{ID: word2}), none},
		{"the newest word of the start lies beside the data of an older one", one(start("", word1, word2), startsNothing(word2, makes(word1)), word(etcdpage.Word{ID: word2, Go: true})), memory{}, put(0, etcdpage.Word{ID: word1}), none},
		{"the page has not shown the word of the data for five seconds", one(start("", word1, word2), startsNothing(word2, makes(word1)), word(etcdpage.Word{ID: word1, Again: 4})), since(5 * time.Second), put(0, etcdpage.Word{ID: word1, Again: 5}), none},
		{"the newest word is tried", one(start("", word1, word2), shows(etcdpage.StateTried, word2), word(etcdpage.Word{ID: word2, Again: 2})), memory{}, seeds("this pod", word1, word2), put(0, etcdpage.Word{ID: word2, Go: true})},
		{"the pod on record has no go in its word", one(start("this pod", word1), shows(etcdpage.StateTried, word1), word(etcdpage.Word{ID: word1})), memory{}, put(0, goes), none},
		{"the page has not shown the word for five seconds", one(start("", word1), shows(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: word1, Again: 4})), since(5 * time.Second), put(0, etcdpage.Word{ID: word1, Again: 5}), none},
		{"the page has not shown the go for five seconds", one(start("this pod", word1), shows(etcdpage.StateTried, word1), word(goes)), since(5 * time.Second), put(0, etcdpage.Word{ID: word1, Go: true, Again: 1}), none},
		{"the pod carries a word without a start", one(formed, shows(etcdpage.StateFailed, word1), word(etcdpage.Word{ID: word1})), memory{}, off(0), none},
		{"a volume of a birth cannot be written for ten minutes", one(start("", word1), page(0, etcdpage.StateUnwritable)), memory{}, step{do: deleteClaim}, step{do: deletePod}},

		{"a member that joins carries a word of a start while nobody answers", three(joining(2), silent(0), silent(1), carries(2, etcdpage.Word{ID: word1})), memory{}, off(2), none},
		{"claims lie beyond the last pod of a StatefulSet that was made anew", three(noRecord, silent(0), silent(1), silent(2), replicas(1), noPod(1), noPod(2)), since(time.Minute), step{do: writeRecords, replicas: 3}, none},
		{"claims lie beyond the last pod, and the record was taken off", three(silent(0), silent(1), silent(2), replicas(1), noPod(1), noPod(2), func(r *reading) { r.records.Formed = nil }), since(time.Minute), step{do: writeRecords, records: etcd.Records{Born: new(other)}, replicas: 3}, none},
	}
	for _, made := range []struct {
		why    string
		is     state
		after  memory
		reason state
		left   state
		claim  step
	}{
		{"its data is lost", stopped(2, etcdpage.StateDataLost), memory{}, page(2, etcdpage.StateNotListed), lacks(2), step{do: join, joining: []int{2}}},
		{"its claim ends", claimGoing(2), memory{}, claimGoing(2), lacks(2), step{do: deletePod, of: 2}},
		{"its volume cannot be written", stopped(2, etcdpage.StateUnwritable), memory{}, stopped(2, etcdpage.StateUnwritable), lacks(2), step{do: deleteClaim, of: 2}},
		{"its etcd has not caught up for ten minutes", all(learning(2, 0), addedAgo(10*time.Minute)), since(10 * time.Minute), page(2, etcdpage.StateNotListed), joining(2), step{do: join, joining: []int{2}}},
		{"its etcd has not caught up for an hour", all(learning(2, 0), addedAgo(time.Hour), sends(2)), since(time.Hour), page(2, etcdpage.StateNotListed), joining(2), step{do: join, joining: []int{2}}},
	} {
		rows = append(rows,
			row{made.why + ", and the member is listed", three(made.is), made.after, step{do: remove, of: 2, ask: []int{0, 1}}, records(3, made.left)},
			row{made.why + ", and the member is off the list", three(without(2), silent(2), made.reason), memory{}, records(3, lacks(2)), made.claim},
			row{made.why + ", and the member is off the record", three(lacks(2), marked(2), made.reason), memory{}, made.claim, map[action]step{join: {do: addLearner, of: 2, ask: []int{0, 1}}, deleteClaim: {do: deletePod, of: 2}}[made.claim.do]},
		)
	}
	rows = append(rows,
		row{"a member that is made anew has a new pod on a new claim", three(lacks(2)), memory{}, step{do: join, joining: []int{2}}, mended(2)},
	)
	for _, c := range rows {
		t.Run(c.name, func(t *testing.T) {
			m := c.after.of(c.read)
			for i, want := range []step{c.want, c.then} {
				got := append(changes(choose(c.read, m, now)), none)[0]
				if diff := differs([]step{want}, []step{got}); diff != "" {
					t.Fatalf("pass %d chooses another change (-want +got):\n%s", i+1, diff)
				}
				makeIt(c.read, got)
				m = m.after(c.read, now)
			}
		})
	}
}

func TestOfTwoRowsThatApplyTheFirstIsMade(t *testing.T) {
	stray := word(etcdpage.Word{ID: word1})
	lagging := all(learning(2, 0), addedAgo(time.Hour))
	unwritten := all(noRecord, stopped(2, etcdpage.StateUnwritable), unmarked(2))
	found := records(3, func(r *reading) { r.records.Formed.From = "found" })
	for _, c := range []struct {
		name string
		read *reading
		want []step
	}{
		{"a word comes off before the record follows the list", three(without(2), silent(2), carries(1, etcdpage.Word{ID: word1})), []step{off(1)}},
		{"the record follows the list before an alarm goes", three(without(2), silent(2), armed(learner(2))), []step{records(3, lacks(2))}},
		{"an alarm goes before a claim", three(lacks(2), claimIs(2, time.Hour), page(2, etcdpage.StateUnwritable), armed(voter(2))), []step{{do: disarm, alarm: etcd.Alarm{Member: voter(2), Type: "NOSPACE"}, ask: []int{0, 1}}, {do: deleteClaim, of: 2}}},
		{"a claim goes before the pod of another", three(lacks(1), claimGoing(1), lacks(2), page(2, etcdpage.StateUnwritable)), []step{{do: deleteClaim, of: 2}}},
		{"a pod on a claim that ends goes before a member is removed", three(wantsOne, lacks(2), claimGoing(2), replicas(3)), []step{records(2, wantsOne, lacks(2))}},
		{"a pod on a claim that ends goes before a member that is not wanted", three(wantsOne, lacks(1), claimGoing(1)), []step{{do: deletePod, of: 1}}},
		{"a member is removed before a learner gets its word", three(added(1, 0), stopped(2, etcdpage.StateDataLost)), []step{put(1, etcdpage.Word{ID: fresh, From: etcdpage.FromCluster, Source: learner(1).String()})}},
		{"a learner that is not wanted goes before it gets its word", three(wantsOne, lacks(1), added(2, 0)), []step{{do: remove, of: 2, ask: []int{0}}, put(2, etcdpage.Word{ID: fresh, From: etcdpage.FromCluster, Source: learner(2).String()})}},
		{"a learner that does not catch up goes before it is marked", three(lagging), []step{{do: remove, of: 2, ask: []int{0, 1}}, {do: markClaim, of: 2}}},
		{"a claim is marked before another member votes", three(unmarked(1), learning(2, revision), marked(2)), []step{{do: markClaim, of: 1}}},
		{"a member votes before an older pod goes", three(learning(2, revision), marked(2), older(1)), []step{{do: promote, of: 2, ask: []int{0, 1}}}},
		{"an older pod of a member without a place goes before another joins", three(joining(1), older(1), joining(2)), []step{{do: replacePod, of: 1}}},
		{"a member goes on record before another is added", three(lacks(1), joining(2)), []step{{do: join, joining: []int{1}}, {do: addLearner, of: 2, ask: []int{0}}}},
		{"a member is added before an older pod is evicted", three(joining(2), older(0)), []step{{do: addLearner, of: 2, ask: []int{0, 1}}}},
		{"two reasons take two members one after another", three(stopped(1, etcdpage.StateDataLost), claimGoing(2)), []step{{do: remove, of: 1, ask: []int{0}}}},
		{"of two with a reason the higher goes first", three(claimGoing(1), claimGoing(2)), []step{{do: remove, of: 2, ask: []int{0}}}},
		{"where all have a reason the others are asked", three(claimGoing(0), claimGoing(1), claimGoing(2)), []step{{do: remove, of: 2, ask: []int{0, 1}}}},

		{"a cluster goes on record before the claim of a member that it lists is looked at", three(unwritten), []step{found}},
		{"a cluster goes on record before the pod of a member that it lists is looked at", three(unwritten, claimGoing(2)), []step{found}},

		{"a word comes off before its pod is replaced", one(formed, answers(other), older(0), stray), []step{off(0)}},
		{"a start is recorded before an unanswered pod is replaced", one(older(0)), []step{seeds("", fresh)}},
		{"a start is recorded before a word of none comes off", one(stray), []step{seeds("", fresh)}},
		{"an unanswered pod is replaced before its word comes off", one(formed, older(0), stray), []step{replace}},
		{"an unanswered pod is replaced before a start goes on", one(start("", word1), older(0), shows(etcdpage.StateNoData, "")), []step{replace}},
		{"an unanswered pod is replaced before the word of its data is put on", one(start("", word1, word2), older(0), startsNothing(word1, makes(word2)), stray), []step{replace}},
		{"a claim that cannot be written goes before its older pod", one(start("", word1), older(0), page(0, etcdpage.StateUnwritable)), []step{{do: deleteClaim}}},
		{"a new word is recorded before the last one is put on", one(start("another", word1, word2), shows(etcdpage.StateTried, word1), stray), []step{seeds("", word1, word2, fresh)}},
		{"a new word is recorded before the last one is written again", one(start("this pod", word1), shows(etcdpage.StateNoData, ""), word(goes)), []step{seeds("", word1, fresh)}},
		{"the newest word is put on before an older one is written again", one(start("", word1, word2), shows(etcdpage.StateNoData, ""), stray), []step{put(0, etcdpage.Word{ID: word2})}},
	} {
		if diff := differs(c.want, changes(choose(c.read, since(time.Hour).of(c.read), now))); diff != "" {
			t.Errorf("%s: other changes are made (-want +got):\n%s", c.name, diff)
		}
	}
}

func TestOfTwoThatJoinTheOneThatWaitsLongestIsAdded(t *testing.T) {
	for _, c := range []struct {
		name  string
		asked [3]time.Duration
		want  int
	}{
		{"neither was asked", [3]time.Duration{}, 1},
		{"the first was asked", [3]time.Duration{1: time.Second}, 2},
		{"the second was asked before the first", [3]time.Duration{1: time.Second, 2: time.Minute}, 2},
		{"the first was asked before the second", [3]time.Duration{1: time.Minute, 2: time.Second}, 1},
	} {
		r := three(joining(1), joining(2))
		m := since(0).of(r)
		for i, ago := range c.asked {
			if ago != 0 {
				m.members[i].asked = now.Add(-ago)
			}
		}
		want := []step{{do: addLearner, of: c.want, ask: []int{0}}}
		if diff := differs(want, changes(choose(r, m, now))); diff != "" {
			t.Errorf("%s: another is added (-want +got):\n%s", c.name, diff)
		}
	}
}

func TestAClusterWhoseEtcdNamesNoVersionIsRefusedAndNotRecorded(t *testing.T) {
	r := one(start("this pod", word1), answers(makes(word1)), func(r *reading) { r.members[0].answer.Version = "unknown" })
	s := changes(choose(r, memory{}, now))[0]
	s.records.Says = say(r, memory{}, now, s.records, "")
	if err := s.records.Write(r.set); s.do != writeRecords || err == nil || len(r.set.Annotations) != 0 {
		t.Errorf("the choice %d leaves %v on record: %v", s.do, r.set.Annotations, err)
	}
}

func TestNothingIsChangedWithoutItsGrounds(t *testing.T) {
	carried := word(etcdpage.Word{ID: word1})
	otherCluster := func(r *reading) { r.members[0].page.Tried.Cluster = other }
	joined := func(i int) state {
		return carries(i, etcdpage.Word{ID: word1, From: etcdpage.FromCluster, Source: learner(i).String()})
	}
	twoClusters := func(r *reading) {
		noRecord(r)
		r.members[1].answer.Cluster = makes(word2)
	}
	for _, c := range []struct {
		name  string
		read  *reading
		after time.Duration
	}{
		{"a learner that has never run carries its word", three(added(2, 0), joined(2), shows(etcdpage.StateRuns, "")), 5*time.Second - 1},
		{"a learner whose pod ends has no word", three(added(2, 0), ends(2)), time.Hour},
		{"a learner's word was written again five times", three(added(2, 0), carries(2, etcdpage.Word{ID: word1, From: etcdpage.FromCluster, Source: learner(2).String(), Again: 5})), time.Hour},
		{"a learner does not hold all", three(learning(2, revision-1), marked(2)), 0},
		{"a learner does not say what it holds", three(learning(2, 0), marked(2)), 0},
		{"a learner that holds all has a claim that the cache lacks", three(learning(2, revision), noClaim(2)), 0},
		{"a learner that holds all is on a pod that ends", three(learning(2, revision), marked(2), ends(2)), 0},
		{"a learner does not hold all after less than ten minutes", three(learning(2, 0), marked(2), addedAgo(10*time.Minute-1)), time.Hour},
		{"a learner does not hold all, and was sent the database less than ten minutes ago", three(learning(2, 0), marked(2), addedAgo(59*time.Minute)), 10*time.Minute - 1},
		{"a learner that is being sent the database does not hold all", three(learning(2, 0), marked(2), addedAgo(59*time.Minute), sends(2)), time.Hour},
		{"a member is not wanted, and member 0 does not serve", three(wantsOne, silent(0), leads(1)), 0},
		{"a member is not wanted, and no leader is known", three(wantsOne, leads(9)), 0},
		{"a member is not wanted, and two name two leaders", three(wantsOne, func(r *reading) { r.members[1].answer.Leader = voter(1) }), 0},
		{"a voter has lost its data beside one that does not serve", three(stopped(2, etcdpage.StateDataLost), silent(1)), 0},
		{"a voter has lost its data beside a learner", three(learning(1, 0), marked(1), stopped(2, etcdpage.StateDataLost)), 0},
		{"a member that is to join says something else than NotListed", three(joining(2), page(2, etcdpage.StateFailed)), time.Hour},
		{"a member that is to join runs a member that was removed", three(joining(2), runs(2, voter(2), nil), answersAlone(2)), time.Hour},
		{"a member that is to join is on a pod that ends", three(joining(2), ends(2)), time.Hour},
		{"a second member is to join beside a learner", three(added(1, 0), joined(1), joining(2)), 0},
		{"a member is missing beside a voter on record that does not serve", three(lacks(1), silent(2)), time.Hour},
		{"a member is missing, and the claim beyond the last pod ends", three(lacks(2), noPod(2), claimGoing(2), replicas(2)), time.Hour},
		{"two members are missing, and the claim of the first beyond the last pod ends", three(lacks(1), noPod(1), claimGoing(1), lacks(2), noPod(2), noClaim(2), replicas(1)), time.Hour},
		{"a volume cannot be written for less than ten minutes", three(stopped(2, etcdpage.StateUnwritable), claimIs(2, 10*time.Minute-1)), time.Hour},
		{"a volume cannot be read", three(stopped(2, etcdpage.StateUnreadable)), time.Hour},
		{"a member without a place has an older pod on a claim that ends", three(lacks(2), noPod(2), claimGoing(2)), time.Hour},
		{"a list names a member at no pod", three(older(0), lists(func(list []etcd.Listed) []etcd.Listed {
			return append(list, etcd.Listed{ID: 1, Name: "x", PeerURLs: []string{"https://elsewhere:2380"}})
		})), time.Hour},
		{"two clusters answer, and none is on record", three(twoClusters, older(0)), time.Hour},

		{"a follower is older, and another has served for less than 45 s", three(older(1)), 45*time.Second - 1},
		{"a follower is older, and another does not serve", three(older(1), silent(2)), time.Hour},
		{"a follower is older, and the others are not connected", three(older(1), cutOff(2)), time.Hour},
		{"a follower is older, and another's metrics are not known", three(older(1), func(r *reading) { r.members[2].answer.Unmeasured = errRefused }), time.Hour},
		{"a follower is older, and another pod ends", three(older(1), ends(2)), time.Hour},
		{"a follower is older, and another is a learner", three(older(1), learning(2, 0), marked(2)), time.Hour},
		{"a follower is older, and its claim ends beside one that does not serve", three(older(1), claimGoing(1), silent(2)), time.Hour},
		{"a follower is older, and its template is not observed", three(older(1), unobserved), time.Hour},
		{"a learner is older", three(learning(2, 0), marked(2), older(2)), time.Minute},

		{"three do not answer, and one is older", three(silent(0), silent(1), silent(2), older(1)), time.Hour},
		{"the word of a learner stays while nobody answers", three(added(2, 0), joined(2), silent(0), silent(1)), time.Hour},
		{"a claim that ends lies beyond the last pod, and there is no record", three(noRecord, silent(0), silent(1), silent(2), replicas(1), noPod(1), claimGoing(1), noPod(2), noClaim(2)), time.Hour},
		{"claims lie beyond the last pod, and nobody has answered for less than a minute", three(noRecord, silent(0), silent(1), silent(2), replicas(1), noPod(1), noPod(2)), time.Minute - 1},
		{"claims lie beyond the last pod, and a cluster is on record", three(lacks(1), lacks(2), silent(0), noPod(1), noPod(2), replicas(1)), time.Hour},
		{"the volume of a member with data cannot be written, and nobody answers", one(born, marked(0), page(0, etcdpage.StateUnwritable)), time.Hour},
		{"the volume of a member on record cannot be written, and nobody answers", one(formed, page(0, etcdpage.StateUnwritable)), time.Hour},
		{"the volume of a member on record cannot be written, its claim ends, and nobody answers", one(formed, page(0, etcdpage.StateUnwritable), claimGoing(0)), time.Hour},
		{"the volume of a birth cannot be written for less than ten minutes", one(start("", word1), page(0, etcdpage.StateUnwritable), claimIs(0, 10*time.Minute-1)), time.Hour},
		{"the volume of a birth cannot be written, and its claim ends without a pod", one(start("", word1), noPod(0), claimGoing(0)), time.Hour},
		{"the claim of a birth ends, and its page says something else", one(start("", word1), claimGoing(0)), time.Hour},

		{"a formed tenant whose volume shows nothing", one(formed, shows(etcdpage.StateNoData, "")), time.Hour},
		{"a tenant that was born and whose volume shows nothing", one(born, shows(etcdpage.StateNoData, "")), time.Hour},
		{"a StatefulSet without a birth", one(noBirth, shows(etcdpage.StateNoData, "")), time.Hour},
		{"a word while another cluster than the one on record answers", one(formed, answers(makes(word1)), carried), time.Hour},
		{"a start beside a cluster on record", one(formed, start("", word1), shows(etcdpage.StateNoData, "")), 0},

		{"a pod whose claim ends, and the cluster answers", one(formed, answers(other), marked(0), older(0), claimGoing(0)), time.Hour},
		{"an unanswered pod whose claim ends", one(formed, older(0), claimGoing(0)), time.Hour},
		{"an unanswered pod whose claim ends, under a start", one(start("", word1), older(0), claimGoing(0)), time.Hour},
		{"a pod whose claim the cache lacks", one(formed, answers(other), older(0), noClaim(0)), time.Hour},
		{"a pod of an older template before the StatefulSet controller has seen the newest", one(formed, answers(other), marked(0), older(0), unobserved), time.Hour},
		{"an unanswered pod of an older template before the StatefulSet controller has seen the newest", one(formed, older(0), unobserved), time.Hour},
		{"a pod of an older template that ends", one(formed, answers(other), marked(0), older(0), ends(0)), time.Hour},
		{"an unanswered pod of an older template that ends", one(formed, older(0), ends(0)), time.Hour},
		{"a pod of an older template, unanswered for less than a minute", one(formed, older(0)), time.Minute - 1},
		{"an unanswered pod of the newest template", one(formed), time.Hour},
		{"a pod of an older template, unanswered for less than a minute under a start", one(start("", word1), older(0), shows(etcdpage.StateForeign, "")), time.Minute - 1},

		{"a pod that ends has no word of the start", one(start("", word1), shows(etcdpage.StateNoData, ""), ends(0)), 0},
		{"a pod that ends has tried an older word of the start", one(start("", word1, word2), shows(etcdpage.StateTried, word1), carried, ends(0)), 0},
		{"a pod that ends has an older word beside the data of the newest", one(start("", word1, word2), startsNothing(word1, makes(word2)), carried, ends(0)), 0},
		{"a word beside data of a cluster that the start does not make", one(start("", word1), startsNothing(word1, other), carried), time.Hour},
		{"an older word with which the helper starts nothing, and there is no data", one(start("", word1, word2), shows(etcdpage.StateFailed, word1), carried), time.Hour},
		{"the word of the data, which the helper has read", one(start("", word1, word2), startsNothing(word1, makes(word1)), carried), time.Hour},
		{"a page that does not answer", one(start("", word1)), time.Hour},
		{"a word whose cluster the operator reckons otherwise", one(start("", word1), shows(etcdpage.StateTried, word1), carried, otherCluster), time.Hour},
		{"a go for a word whose cluster the operator reckons otherwise", one(start("this pod", word1), shows(etcdpage.StateTried, word1), carried, otherCluster), time.Hour},
		{"a word that the page has not shown for less than five seconds", one(start("", word1), shows(etcdpage.StateNoData, ""), carried), 5*time.Second - 1},
		{"a word that was written again five times", one(start("", word1), shows(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: word1, Again: 5})), time.Hour},
		{"a word that the page does not show, and that no page answers for", one(start("", word1), carried), time.Hour},
		{"a go that etcd runs by", one(start("this pod", word1), shows(etcdpage.StateRuns, word1), word(goes)), time.Hour},
		{"a state that a newer helper has", one(start("", word1), shows("Mended", "")), time.Hour},

		{"a cluster whose members are not listed", one(noBirth, answers(other), answersAlone(0)), 0},
		{"the cluster of the start, whose members are not listed", one(start("this pod", word1), answers(makes(word1)), answersAlone(0)), 0},
		{"the cluster of the start, which the page does not name yet", one(start("this pod", word1), answers(makes(word1)), unnamed), time.Hour},
		{"the cluster of the start, while the page names the one of another word", one(start("this pod", word1, word2), answers(makes(word1)), func(r *reading) { r.members[0].page.Cluster = new(makes(word2)) }), time.Hour},
		{"the cluster of the start, whose note cannot be written", one(start("this pod", word1), answers(makes(word1)), unnoted), time.Hour},
		{"the cluster of the start, whose page does not answer", one(start("this pod", word1), answers(makes(word1)), noPage), time.Hour},
		{"the cluster of the start, which the page named before its etcd ran", one(start("this pod", word1), answers(makes(word1)), func(r *reading) { r.members[0].page.State = etcdpage.StateFailed }), time.Hour},
		{"the cluster of the start, which the page of an older template has not named for less than a minute", one(start("this pod", word1), answers(makes(word1)), unnamed, older(0)), time.Minute - 1},
		{"the cluster of the start, which the page does not name under a claim that ends", one(start("this pod", word1), answers(makes(word1)), unnamed, older(0), claimGoing(0)), time.Hour},
		{"a cluster that the start does not make, under an older template", one(start("this pod", word1), answers(other), older(0)), time.Hour},
		{"a cluster that the start does not make and the page does not name, under an older template", one(start("this pod", word1), answers(other), unnamed, older(0)), time.Hour},
	} {
		if got := changes(choose(c.read, since(c.after).of(c.read), now)); len(got) != 0 {
			t.Errorf("%s: %+v is made", c.name, got)
		}
	}
}

func TestATimeIsCountedFromTheFirstPassOfOnePodThatSawIt(t *testing.T) {
	ago := now.Add(-time.Hour)
	unshown := one(start("", word1), shows(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: word1}))
	unanswered := one(formed, older(0))
	serving := one(formed, answers(other))
	nextPod := func(r *reading) { r.members[0].pod.UID = "pod-9" }
	type counted struct{ unanswered, unshown, seen, served, alone time.Time }
	for _, c := range []struct {
		name   string
		before *reading
		read   *reading
		want   counted
	}{
		{"it goes on", unanswered, unanswered, counted{unanswered: ago, seen: ago}},
		{"a page is no answer of the cluster", unanswered, one(older(0), shows(etcdpage.StateNoData, "")), counted{unanswered: ago, seen: ago}},
		{"a status is no answer of the cluster", unanswered, one(older(0), answers(other), answersAlone(0)), counted{unanswered: ago, seen: ago}},
		{"the cluster answers", unanswered, one(older(0), answers(other)), counted{seen: ago, served: now}},
		{"the cluster of the start answers, and the page names it", unanswered, one(start("", word1), answers(makes(word1))), counted{seen: ago, served: now}},
		{"the cluster of the start answers, and the page does not name it", unanswered, one(start("", word1), answers(makes(word1)), unnamed), counted{unanswered: ago, seen: ago, served: now}},
		{"a cluster that the start does not make answers, and the page does not name it", unanswered, one(start("", word1), answers(other), unnamed), counted{seen: ago, served: now}},
		{"another pod begins anew", unanswered, one(older(0), nextPod), counted{unanswered: ago, seen: now}},
		{"a voter goes on serving", serving, serving, counted{seen: ago, served: ago}},
		{"a voter on another pod begins anew", serving, one(formed, answers(other), nextPod), counted{seen: now, served: now}},
		{"a voter that does not serve begins anew", serving, unanswered, counted{unanswered: now, seen: ago}},
		{"a voter answers only itself", three(), three(answersAlone(0)), counted{seen: ago, alone: now}},
		{"a word goes on being unshown", unshown, unshown, counted{unanswered: ago, unshown: ago, seen: ago}},
		{"a word written again begins anew", unshown, one(shows(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: word1, Again: 1})), counted{unanswered: ago, unshown: now, seen: ago}},
		{"a word is shown", unshown, one(shows(etcdpage.StateTried, word1), word(etcdpage.Word{ID: word1})), counted{unanswered: ago, seen: ago}},
		{"a page that does not answer shows nothing and misses nothing", unshown, one(word(etcdpage.Word{ID: word1})), counted{unanswered: ago, seen: ago}},
	} {
		m := memory{}.after(c.before, ago).after(c.read, now)
		of := m.members[0]
		if got := (counted{m.unanswered, of.unshown, of.seen, of.served, of.alone}); got != c.want {
			t.Errorf("%s: it remembers %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestTwoVotersAreApartOnceNeitherHoldsAConnectionToTheOther(t *testing.T) {
	half := func(r *reading) {
		r.members[1].answer.Connected = []etcdpage.ID{voter(0)}
	}
	for _, c := range []struct {
		name string
		read *reading
		want bool
	}{
		{"both hold none", three(half, func(r *reading) { r.members[2].answer.Connected = []etcdpage.ID{voter(0)} }), true},
		{"one of the two holds one", three(half), false},
		{"one's metrics are not known", three(half, func(r *reading) {
			r.members[2].answer.Connected, r.members[2].answer.Unmeasured = nil, errRefused
		}), false},
		{"one does not serve", three(half, silent(2)), false},
	} {
		if m := (memory{}).after(c.read, now); m.apart[1][2].IsZero() == c.want || !m.apart[0][1].IsZero() || !m.apart[0][2].IsZero() {
			t.Errorf("%s: it remembers %+v", c.name, m.apart)
		}
	}
}

func TestTheNextPassComesWhenSomethingCanHappen(t *testing.T) {
	for _, c := range []struct {
		name    string
		read    *reading
		changed bool
		ago     time.Duration
		want    time.Duration
	}{
		{"at rest", three(), false, 0, time.Minute},
		{"after a change", three(), true, 0, time.Second},
		{"under a start", one(start("", word1)), false, 0, time.Second},
		{"with a member that joins", three(joining(2)), false, 0, time.Second},
		{"with a word on a pod", three(carries(2, etcdpage.Word{ID: word1})), false, 0, time.Second},
		{"with a pod that ends", three(ends(2)), false, 0, time.Second},
		{"when an unanswered pod of an older template has had its minute", one(formed, older(0)), false, 20 * time.Second, 40 * time.Second},
		{"with an unanswered pod of the newest template", one(formed), false, 20 * time.Second, time.Minute},
		{"when the voters beside an older one have served long enough", three(older(1)), false, 20 * time.Second, 25 * time.Second},
	} {
		if got := again(c.read, c.changed, since(c.ago).of(c.read), now); got != c.want {
			t.Errorf("%s: the next pass comes after %s, want %s", c.name, got, c.want)
		}
	}
}
