// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	first  = "00000000-0000-4000-8000-000000000001"
	second = "00000000-0000-4000-8000-000000000002"
	fresh  = "00000000-0000-4000-8000-00000000000f"

	other = etcdpage.ID(0xa5)
	voter = etcdpage.ID(0xb6)
)

var now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

func makes(word string) etcdpage.ID { return empty().reckoned(word) }

func empty() *reading {
	return &reading{
		cp:    &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"}},
		set:   &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Generation: 3}, Status: appsv1.StatefulSetStatus{ObservedGeneration: 3, UpdateRevision: "new"}},
		birth: &etcd.Birth{From: etcdpage.FromEmpty}, wanted: 1,
		claim:   &corev1.PersistentVolumeClaim{},
		unpaged: errors.New("connection refused"), unasked: errors.New("connection refused"),
		fresh: fresh,
	}
}

func member(changes ...func(*reading)) *reading {
	r := empty()
	r.pod = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "pod-1", Labels: map[string]string{"controller-revision-hash": "new"}}}
	for _, change := range changes {
		change(r)
	}
	return r
}

func noBirth(r *reading) { r.birth = nil }

func born(r *reading) { r.records.Born = new(makes(first)) }

func formed(r *reading) {
	born(r)
	r.records.Formed = &etcd.Formed{Cluster: other, From: etcdpage.FromEmpty, Minor: "3.7", Voters: []etcd.Voter{{Name: "dev-etcd-0", ID: voter}}}
}

func start(to string, words ...string) func(*reading) {
	return func(r *reading) {
		r.records.Seeding = &etcd.Seeding{From: etcdpage.FromEmpty, Member: "dev-etcd-0", Words: words}
		if to != "" {
			r.records.Seeding.Go = r.pod.UID
			if to != "this pod" {
				r.records.Seeding.Go = "pod-0"
			}
		}
	}
}

func word(w etcdpage.Word) func(*reading) {
	return func(r *reading) {
		w.From = etcdpage.FromEmpty
		r.word = &w
		raw, err := etcdpage.WriteWord(w)
		if err != nil {
			panic(err)
		}
		r.pod.Annotations = map[string]string{"lodia.io/etcd-start": string(raw)}
	}
}

func page(state etcdpage.State, word string) func(*reading) {
	return func(r *reading) {
		r.page, r.unpaged = &etcdpage.Page{State: state, Word: word}, nil
		if state == etcdpage.StateTried {
			r.page.Tried = &etcdpage.Trial{Cluster: makes(word)}
		}
	}
}

func answers(cluster etcdpage.ID) func(*reading) {
	return func(r *reading) {
		page(etcdpage.StateRuns, "")(r)
		r.page.Cluster = &cluster
		r.answer, r.unasked = &etcd.Answer{Cluster: cluster, Member: voter, Version: "3.7.5", Voters: []etcd.Voter{{Name: "dev-etcd-0", ID: voter}}}, nil
	}
}

func startsNothing(word string, beside etcdpage.ID) func(*reading) {
	return func(r *reading) {
		page(etcdpage.StateFailed, word)(r)
		r.page.Cluster = &beside
	}
}

func noPage(r *reading) { r.page, r.unpaged = nil, errors.New("connection refused") }

func unnamed(r *reading) { r.page.Cluster = nil }

func unnoted(r *reading) { r.page.Cluster, r.page.Failed = nil, "no space left on device" }

func forItselfAlone(r *reading) { r.answer.NotRead = errors.New("timed out") }

func older(r *reading) { r.pod.Labels["controller-revision-hash"] = "old" }

func unobserved(r *reading) { r.set.Status.ObservedGeneration = 2 }

func ends(r *reading) { r.pod.DeletionTimestamp = new(metav1.NewTime(now)) }

func claimEnds(r *reading) { r.claim.DeletionTimestamp = new(metav1.NewTime(now)) }

func claimUnseen(r *reading) { r.claim = nil }

func since(ago time.Duration) memory {
	return memory{unanswered: now.Add(-ago), unshown: now.Add(-ago)}
}

func (m memory) of(r *reading) memory {
	if r.pod != nil {
		m.pod, m.word = r.pod.UID, r.pod.Annotations["lodia.io/etcd-start"]
	}
	return m.after(r, now)
}

func makeIt(r *reading, c change) {
	switch c.do {
	case nothing:
	case writeRecords:
		r.records = c.records
	case writeWord:
		word(c.word)(r)
	case takeWordOff:
		r.word, r.pod.Annotations = nil, nil
	case deletePod:
		ends(r)
	}
}

var (
	takeOff = change{do: takeWordOff}
	remove  = change{do: deletePod}
	none    = change{}
)

func put(w etcdpage.Word) change {
	w.From = etcdpage.FromEmpty
	return change{do: writeWord, word: w}
}

func seeds(to string, words ...string) change {
	r := member(start(to, words...))
	return change{do: writeRecords, records: r.records}
}

func forms(from etcdpage.From, word string, cluster, born etcdpage.ID) change {
	c := change{do: writeRecords, records: etcd.Records{
		Born:   &born,
		Formed: &etcd.Formed{Cluster: cluster, From: from, Minor: "3.7", Voters: []etcd.Voter{{Name: "dev-etcd-0", ID: voter}}},
	}}
	if word != "" {
		c.records.Says = &etcd.Says{Started: &etcd.Started{Cluster: cluster, From: from, Member: "dev-etcd-0", Word: word}}
	}
	return c
}

func TestEachRowMakesItsChangeAndThenTheNext(t *testing.T) {
	for _, c := range []struct {
		name  string
		read  *reading
		after memory
		want  change
		then  change
	}{
		{"the cluster on record answers, and the pod carries a word", member(formed, answers(other), word(etcdpage.Word{ID: first, Go: true})), memory{}, takeOff, none},
		{"the cluster on record answers from a pod of an older template", member(formed, answers(other), older), memory{}, remove, none},
		{"the cluster on record answers", member(formed, answers(other)), memory{}, none, none},

		{"the cluster of the start answers", member(start("this pod", first), answers(makes(first)), word(etcdpage.Word{ID: first, Go: true})), memory{}, forms("empty", first, makes(first), makes(first)), takeOff},
		{"the cluster of an earlier word of the start answers", member(start("", first, second), answers(makes(first))), memory{}, forms("empty", first, makes(first), makes(first)), none},
		{"the cluster of the start answers beside a word that does not hold", member(start("", first), answers(makes(first)), func(r *reading) { r.page.Failed = "the volume holds data" }), memory{}, forms("empty", first, makes(first), makes(first)), none},
		{"a cluster answers and nothing is on record", member(noBirth, answers(other)), memory{}, forms("found", "", other, other), none},
		{"a cluster answers and only the first one is on record", member(born, answers(other)), memory{}, forms("found", "", other, makes(first)), none},
		{"another cluster than the one on record answers", member(formed, answers(makes(first))), memory{}, none, none},
		{"a cluster answers that no word of the start makes", member(start("this pod", first), answers(other)), memory{}, none, none},

		{"the page of a pod of an older template has not named the cluster of the start for a minute", member(start("this pod", first), answers(makes(first)), unnamed, older), since(time.Minute), remove, none},
		{"a pod of an older template has not written the note of the start's cluster for a minute", member(start("this pod", first), answers(makes(first)), unnoted, older), since(time.Minute), remove, none},
		{"the page of a pod of an older template has not answered beside the cluster of the start for a minute", member(start("this pod", first), answers(makes(first)), noPage, older), since(time.Minute), remove, none},

		{"a birth has no start yet", empty(), memory{}, seeds("", fresh), none},
		{"nobody has answered from a pod of an older template for a minute", member(formed, older), since(time.Minute), remove, none},
		{"an etcd of an older template has answered for itself alone for a minute", member(formed, answers(other), forItselfAlone, older), since(time.Minute), remove, none},
		{"nobody has answered from a pod of an older template for a minute under a start", member(start("", first), older), since(time.Minute), remove, none},
		{"only the page of a pod of an older template has answered for a minute under a start", member(start("this pod", first), older, page(etcdpage.StateForeign, "")), since(time.Minute), remove, none},
		{"the volume of the pod that was told to go shows nothing", member(start("this pod", first), page(etcdpage.StateNoData, first), word(etcdpage.Word{ID: first, Go: true})), memory{}, seeds("", first, fresh), put(etcdpage.Word{ID: fresh})},
		{"the volume shows nothing under the successor of the pod that was told to go", member(start("another", first), page(etcdpage.StateNoData, "")), memory{}, seeds("", first, fresh), put(etcdpage.Word{ID: fresh})},
		{"the successor of the pod that was told to go has tried the word", member(start("another", first), page(etcdpage.StateTried, first), word(etcdpage.Word{ID: first})), memory{}, seeds("", first, fresh), put(etcdpage.Word{ID: fresh})},
		{"the pod has no word of the start", member(start("", first), page(etcdpage.StateNoData, "")), memory{}, put(etcdpage.Word{ID: first}), none},
		{"the pod has an older word of the start", member(start("", first, second), page(etcdpage.StateNoData, first), word(etcdpage.Word{ID: first, Go: true})), memory{}, put(etcdpage.Word{ID: second}), none},
		{"the pod has tried an older word of the start", member(start("", first, second), page(etcdpage.StateTried, first), word(etcdpage.Word{ID: first})), memory{}, put(etcdpage.Word{ID: second}), none},
		{"the pod that was told to go has tried an older word", member(start("this pod", first, second), page(etcdpage.StateTried, first), word(etcdpage.Word{ID: first})), memory{}, put(etcdpage.Word{ID: second}), none},
		{"an older word of the start lies beside the data of the newest", member(start("", first, second), startsNothing(first, makes(second)), word(etcdpage.Word{ID: first})), memory{}, put(etcdpage.Word{ID: second}), none},
		{"an older word lies beside the data of the newest on the pod that was told to go", member(start("this pod", first, second), startsNothing(first, makes(second)), word(etcdpage.Word{ID: first})), memory{}, put(etcdpage.Word{ID: second}), none},
		{"the newest word of the start lies beside the data of an older one", member(start("", first, second), startsNothing(second, makes(first)), word(etcdpage.Word{ID: second, Go: true})), memory{}, put(etcdpage.Word{ID: first}), none},
		{"the page has not shown the word of the data for five seconds", member(start("", first, second), startsNothing(second, makes(first)), word(etcdpage.Word{ID: first, Again: 4})), since(5 * time.Second), put(etcdpage.Word{ID: first, Again: 5}), none},
		{"the newest word is tried", member(start("", first, second), page(etcdpage.StateTried, second), word(etcdpage.Word{ID: second, Again: 2})), memory{}, seeds("this pod", first, second), put(etcdpage.Word{ID: second, Go: true})},
		{"the pod on record has no go in its word", member(start("this pod", first), page(etcdpage.StateTried, first), word(etcdpage.Word{ID: first})), memory{}, put(etcdpage.Word{ID: first, Go: true}), none},
		{"the page has not shown the word for five seconds", member(start("", first), page(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: first, Again: 4})), since(5 * time.Second), put(etcdpage.Word{ID: first, Again: 5}), none},
		{"the page has not shown the go for five seconds", member(start("this pod", first), page(etcdpage.StateTried, first), word(etcdpage.Word{ID: first, Go: true})), since(5 * time.Second), put(etcdpage.Word{ID: first, Go: true, Again: 1}), none},
		{"the pod carries a word without a start", member(formed, page(etcdpage.StateFailed, first), word(etcdpage.Word{ID: first})), memory{}, takeOff, none},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := c.after.of(c.read)
			for i, want := range []change{c.want, c.then} {
				got := choose(c.read, m, now)
				if diff := cmp.Diff(want, got, cmp.AllowUnexported(change{}), cmpopts.EquateEmpty()); diff != "" {
					t.Fatalf("pass %d chooses another change (-want +got):\n%s", i+1, diff)
				}
				makeIt(c.read, got)
				m = m.after(c.read, now)
			}
		})
	}
}

func TestOfTwoRowsThatApplyTheFirstIsMade(t *testing.T) {
	stray := word(etcdpage.Word{ID: first})
	for _, c := range []struct {
		name string
		read *reading
		want change
	}{
		{"a word comes off before its pod is replaced", member(formed, answers(other), older, stray), takeOff},
		{"a start is recorded before an unanswered pod is replaced", member(older), seeds("", fresh)},
		{"a start is recorded before a word of none comes off", member(stray), seeds("", fresh)},
		{"an unanswered pod is replaced before its word comes off", member(formed, older, stray), remove},
		{"an unanswered pod is replaced before a start goes on", member(start("", first), older, page(etcdpage.StateNoData, "")), remove},
		{"an unanswered pod is replaced before the word of its data is put on", member(start("", first, second), older, startsNothing(first, makes(second)), stray), remove},
		{"a new word is recorded before the last one is put on", member(start("another", first, second), page(etcdpage.StateTried, first), stray), seeds("", first, second, fresh)},
		{"a new word is recorded before the last one is written again", member(start("this pod", first), page(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: first, Go: true})), seeds("", first, fresh)},
		{"the newest word is put on before an older one is written again", member(start("", first, second), page(etcdpage.StateNoData, ""), stray), put(etcdpage.Word{ID: second})},
	} {
		if diff := cmp.Diff(c.want, choose(c.read, since(time.Hour).of(c.read), now), cmp.AllowUnexported(change{}), cmpopts.EquateEmpty()); diff != "" {
			t.Errorf("%s: another change is made (-want +got):\n%s", c.name, diff)
		}
	}
}

func TestAClusterWhoseEtcdNamesNoVersionIsRefusedAndNotRecorded(t *testing.T) {
	r := member(start("this pod", first), answers(makes(first)))
	r.answer.Version = "unknown"
	c := choose(r, memory{}, now)
	c.records.Says = say(r, c.records)
	if err := c.records.Write(r.set); c.do != writeRecords || err == nil || len(r.set.Annotations) != 0 {
		t.Errorf("the choice %d leaves %v on record: %v", c.do, r.set.Annotations, err)
	}
}

func TestNothingIsChangedWithoutItsGrounds(t *testing.T) {
	carries := word(etcdpage.Word{ID: first})
	goes := word(etcdpage.Word{ID: first, Go: true})
	otherCluster := func(r *reading) { r.page.Tried.Cluster = other }
	unlisted := func(r *reading) { r.answer.NotListed = errors.New("timed out") }
	for _, c := range []struct {
		name  string
		read  *reading
		after time.Duration
	}{
		{"a formed tenant whose volume shows nothing", member(formed, page(etcdpage.StateNoData, "")), time.Hour},
		{"a tenant that was born and whose volume shows nothing", member(born, page(etcdpage.StateNoData, "")), time.Hour},
		{"a StatefulSet without a birth", member(noBirth, page(etcdpage.StateNoData, "")), time.Hour},
		{"a word while another cluster than the one on record answers", member(formed, answers(makes(first)), carries), time.Hour},
		{"a start beside a cluster on record", member(formed, start("", first), page(etcdpage.StateNoData, "")), 0},

		{"a pod whose claim ends, and the cluster answers", member(formed, answers(other), older, claimEnds), time.Hour},
		{"an unanswered pod whose claim ends", member(formed, older, claimEnds), time.Hour},
		{"an unanswered pod whose claim ends, under a start", member(start("", first), older, claimEnds), time.Hour},
		{"a pod whose claim the cache lacks", member(formed, answers(other), older, claimUnseen), time.Hour},
		{"a pod of an older template before the StatefulSet controller has seen the newest", member(formed, answers(other), older, unobserved), time.Hour},
		{"an unanswered pod of an older template before the StatefulSet controller has seen the newest", member(formed, older, unobserved), time.Hour},
		{"a pod of an older template that ends", member(formed, answers(other), older, ends), time.Hour},
		{"an unanswered pod of an older template that ends", member(formed, older, ends), time.Hour},
		{"a pod of an older template, unanswered for less than a minute", member(formed, older), time.Minute - 1},
		{"an unanswered pod of the newest template", member(formed), time.Hour},
		{"a pod of an older template, unanswered for less than a minute under a start", member(start("", first), older, page(etcdpage.StateForeign, "")), time.Minute - 1},

		{"a pod that ends has no word of the start", member(start("", first), page(etcdpage.StateNoData, ""), ends), 0},
		{"a pod that ends has tried an older word of the start", member(start("", first, second), page(etcdpage.StateTried, first), carries, ends), 0},
		{"a pod that ends has an older word beside the data of the newest", member(start("", first, second), startsNothing(first, makes(second)), carries, ends), 0},
		{"a word beside data of a cluster that the start does not make", member(start("", first), startsNothing(first, other), carries), time.Hour},
		{"an older word with which the helper starts nothing, and there is no data", member(start("", first, second), page(etcdpage.StateFailed, first), carries), time.Hour},
		{"the word of the data, which the helper has read", member(start("", first, second), startsNothing(first, makes(first)), carries), time.Hour},
		{"a page that does not answer", member(start("", first)), time.Hour},
		{"a word whose cluster the operator reckons otherwise", member(start("", first), page(etcdpage.StateTried, first), carries, otherCluster), time.Hour},
		{"a go for a word whose cluster the operator reckons otherwise", member(start("this pod", first), page(etcdpage.StateTried, first), carries, otherCluster), time.Hour},
		{"a word that the page has not shown for less than five seconds", member(start("", first), page(etcdpage.StateNoData, ""), carries), 5*time.Second - 1},
		{"a word that was written again five times", member(start("", first), page(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: first, Again: 5})), time.Hour},
		{"a word that the page does not show, and that no page answers for", member(start("", first), carries), time.Hour},
		{"a go that etcd runs by", member(start("this pod", first), page(etcdpage.StateRuns, first), goes), time.Hour},
		{"a state that a newer helper has", member(start("", first), page("Mended", "")), time.Hour},

		{"a cluster whose members are not listed", member(noBirth, answers(other), unlisted), 0},
		{"the cluster of the start, whose members are not listed", member(start("this pod", first), answers(makes(first)), unlisted), 0},
		{"the cluster of the start, which the page does not name yet", member(start("this pod", first), answers(makes(first)), unnamed), time.Hour},
		{"the cluster of the start, while the page names the one of another word", member(start("this pod", first, second), answers(makes(first)), func(r *reading) { r.page.Cluster = new(makes(second)) }), time.Hour},
		{"the cluster of the start, whose note cannot be written", member(start("this pod", first), answers(makes(first)), unnoted), time.Hour},
		{"the cluster of the start, whose page does not answer", member(start("this pod", first), answers(makes(first)), noPage), time.Hour},
		{"the cluster of the start, which the page named before its etcd ran", member(start("this pod", first), answers(makes(first)), func(r *reading) { r.page.State = etcdpage.StateFailed }), time.Hour},
		{"the cluster of the start, which the page of an older template has not named for less than a minute", member(start("this pod", first), answers(makes(first)), unnamed, older), time.Minute - 1},
		{"the cluster of the start, which the page does not name under a claim that ends", member(start("this pod", first), answers(makes(first)), unnamed, older, claimEnds), time.Hour},
		{"a cluster that the start does not make, under an older template", member(start("this pod", first), answers(other), older), time.Hour},
		{"a cluster that the start does not make and the page does not name, under an older template", member(start("this pod", first), answers(other), unnamed, older), time.Hour},
		{"the cluster of the start answers for itself alone", member(start("this pod", first), answers(makes(first)), forItselfAlone), 0},
	} {
		if got := choose(c.read, since(c.after).of(c.read), now); got.do != nothing {
			t.Errorf("%s: %+v is made", c.name, got)
		}
	}
}

func TestATimeIsCountedFromTheFirstPassOfOnePodThatSawIt(t *testing.T) {
	shows := member(start("", first), page(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: first}))
	unanswered := member(formed, older)
	for _, c := range []struct {
		name   string
		before *reading
		read   *reading
		want   memory
	}{
		{"it goes on", unanswered, unanswered, memory{unanswered: now.Add(-time.Hour)}},
		{"a page is no answer of the cluster", unanswered, member(older, page(etcdpage.StateNoData, "")), memory{unanswered: now.Add(-time.Hour)}},
		{"a status is no answer of the cluster", unanswered, member(older, answers(other), forItselfAlone), memory{unanswered: now.Add(-time.Hour)}},
		{"the cluster answers", unanswered, member(older, answers(other)), memory{}},
		{"the cluster of the start answers, and the page names it", unanswered, member(start("", first), answers(makes(first))), memory{}},
		{"the cluster of the start answers, and the page does not name it", unanswered, member(start("", first), answers(makes(first)), unnamed), memory{unanswered: now.Add(-time.Hour)}},
		{"a cluster that the start does not make answers, and the page does not name it", unanswered, member(start("", first), answers(other), unnamed), memory{}},
		{"another pod begins anew", unanswered, member(older, func(r *reading) { r.pod.UID = "pod-2" }), memory{unanswered: now}},
		{"a word goes on being unshown", shows, shows, memory{unanswered: now.Add(-time.Hour), unshown: now.Add(-time.Hour)}},
		{"a word written again begins anew", shows, member(page(etcdpage.StateNoData, ""), word(etcdpage.Word{ID: first, Again: 1})), memory{unanswered: now.Add(-time.Hour), unshown: now}},
		{"a word is shown", shows, member(page(etcdpage.StateTried, first), word(etcdpage.Word{ID: first})), memory{unanswered: now.Add(-time.Hour)}},
		{"a page that does not answer shows nothing and misses nothing", shows, member(word(etcdpage.Word{ID: first})), memory{unanswered: now.Add(-time.Hour)}},
	} {
		got := memory{}.after(c.before, now.Add(-time.Hour)).after(c.read, now)
		got.pod, got.word = "", ""
		if got != c.want {
			t.Errorf("%s: it remembers %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestTheNextPassComesWhenSomethingCanHappen(t *testing.T) {
	for _, c := range []struct {
		name string
		read *reading
		made change
		ago  time.Duration
		want time.Duration
	}{
		{"at rest", member(formed, answers(other)), none, 0, time.Minute},
		{"after a change", member(formed, answers(other)), remove, 0, time.Second},
		{"under a start", member(start("", first)), none, 0, time.Second},
		{"with a word on the pod", member(formed, word(etcdpage.Word{ID: first})), none, 0, time.Second},
		{"when an unanswered pod of an older template has had its minute", member(formed, older), none, 20 * time.Second, 40 * time.Second},
		{"with an unanswered pod of the newest template", member(formed), none, 20 * time.Second, time.Minute},
	} {
		if got := again(c.read, c.made, since(c.ago).of(c.read), now); got != c.want {
			t.Errorf("%s: the next pass comes after %s, want %s", c.name, got, c.want)
		}
	}
}
