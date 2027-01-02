// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/versions"
)

type action int

const (
	wait action = iota
	writeRecords
	join
	writeWord
	takeWordOff
	addLearner
	promote
	remove
	moveLeader
	disarm
	evictPod
	replacePod
	deletePod
	markClaim
	deleteClaim
)

// step is a change that a pass can make, or with wait what a row waits for.
type step struct {
	do action
	// of is the member's ordinal.
	of int
	// records and replicas are all that the StatefulSet is to have, but for what the members say.
	records  etcd.Records
	replicas int
	// joining are the members to go on record together, the lowest ordinal first.
	joining []int
	word    etcdpage.Word
	alarm   etcd.Alarm
	// to is the voter that is to lead.
	to int
	// ask are the voters that may be asked for the change, one after another.
	ask []int
	// waits says what the tenant waits for, with a change as long as that is not made.
	waits string
}

// choose goes by its arguments alone, and gives the steps in the order in which they are to be tried until one makes a change.
// Each holds by itself, since etcd or a budget may have refused those before it.
func choose(r *reading, m memory, now time.Time) []step {
	switch {
	case r.stray() != "":
		return []step{{waits: r.stray()}}
	case r.answered():
		return onRecord(r, m, now)
	}
	return append(unsettled(r, m, now), step{waits: awaits(r)})
}

// unsettled is for a pass in which the cluster on record does not answer, or none is on record.
func unsettled(r *reading, m memory, now time.Time) []step {
	steps := append(r.outliving(m, now), r.reclaiming(m, now)...)
	switch {
	case r.torn:
		return steps
	case r.quorum == nil:
		return append(steps, unanswered(r, m, now)...)
	default:
		return append(steps, offRecord(r, m, now)...)
	}
}

func (r *reading) outliving(m memory, now time.Time) []step {
	var steps []step
	for _, i := range r.which(func(i int) bool { return r.outlived(i, m, now) }) {
		steps = append(steps, step{do: deletePod, of: i, waits: fmt.Sprintf("%s is to be deleted, since %s", r.pod(i), claimEnding)})
	}
	return steps
}

func (r *reading) reclaiming(m memory, now time.Time) []step {
	var steps []step
	for _, i := range r.which(func(i int) bool { return r.reclaims(i, m, now) }) {
		steps = append(steps, step{do: deleteClaim, of: i, waits: r.claim(i) + " is to be deleted"})
	}
	return steps
}

func (r *reading) replaces(i int) step {
	return step{do: replacePod, of: i, waits: r.pod(i) + " is of an older template, and is to be deleted"}
}

// onRecord is for a pass in which the cluster on record answers.
func onRecord(r *reading, m memory, now time.Time) []step {
	for i := range r.members {
		if word := r.members[i].word; word != nil && (!r.neverRan(i) || word.From != etcdpage.FromCluster || word.Source != r.listed(i).ID.String()) {
			return []step{{do: takeWordOff, of: i}}
		}
	}
	formed := r.follows(*r.records.Formed, r.replicas(), m, now)
	if least := r.least(); !equal(formed, *r.records.Formed) || r.replicas() > least {
		records := r.records
		records.Formed = &formed
		return []step{{do: writeRecords, records: records, replicas: min(r.replicas(), least)}}
	}
	var steps []step
	if i := slices.IndexFunc(r.quorum.alarms, r.forgotten); i >= 0 {
		steps = append(steps, step{do: disarm, alarm: r.quorum.alarms[i], ask: r.voters(-1, m, now), waits: r.armed(r.quorum.alarms[i])})
	}
	steps = append(steps, r.reclaiming(m, now)...)
	steps = append(steps, r.outliving(m, now)...)
	steps = append(steps, leaves(r, m, now)...)
	for i := range r.members {
		if waits := cmp.Or(r.unclaimed(i), r.stranded(i, m, now), r.stuck(i), r.notNoted(i)); waits != "" && r.isWanted(i) {
			steps = append(steps, step{waits: waits})
		}
	}
	for _, i := range r.which(r.withheld) {
		steps = append(steps, step{waits: fmt.Sprintf("%s is not wanted, and is deleted once %s is healthy again: %s", r.claim(i), r.pod(0), r.unsound(0))})
	}
	for i := range r.members {
		if r.neverRan(i) && r.joins(i) != nil && r.live(i) && r.members[i].word == nil {
			word := etcdpage.Word{ID: r.fresh, From: etcdpage.FromCluster, Source: r.listed(i).ID.String()}
			return append(steps, step{do: writeWord, of: i, word: word, waits: r.joining(i)})
		}
	}
	for i := range r.members {
		if r.unseen(i, m, now) {
			return append(steps, r.sayAgain(i))
		}
	}
	if unmarked := r.unmarked(); len(unmarked) > 0 {
		return append(steps, step{do: markClaim, of: unmarked[0]})
	}
	for i := range r.members {
		switch {
		case !r.learns(i) || !r.isWanted(i) || r.calledOff(i):
		// @todo: a learner that was sent a database keeps its clients waiting up to 7 s more, until etcd-io/etcd#22524 is mended (todo.md).
		case r.holds(i) && r.heldData(i) && r.unfit(i) == "":
			steps = append(steps, step{do: promote, of: i, ask: r.voters(-1, m, now), waits: r.joining(i)})
		default:
			steps = append(steps, step{waits: r.joining(i)})
		}
	}
	for i := range r.members {
		if r.isWanted(i) && r.listed(i) == nil && r.replaceable(i) {
			steps = append(steps, r.replaces(i))
		}
	}
	steps = append(steps, newcomers(r, m, now)...)
	return append(steps, roll(r, m, now)...)
}

// forgotten is an alarm of a member that the cluster does not list any more.
func (r *reading) forgotten(alarm etcd.Alarm) bool {
	return !slices.ContainsFunc(r.quorum.members[:], func(m *etcd.Listed) bool { return m != nil && m.ID == alarm.Member })
}

// voters are those that serve and may be asked for a change, without the one that is to go.
// One that goes later is asked only where no other is left.
func (r *reading) voters(without int, m memory, now time.Time) []int {
	serving := r.which(func(i int) bool { return r.serves(i) && i != without })
	stay := slices.DeleteFunc(slices.Clone(serving), func(i int) bool { return !r.live(i) || !r.isWanted(i) || r.anew(i, m, now) != "" })
	if len(stay) == 0 {
		return serving
	}
	return stay
}

// leaves are the removals, of the members that are not wanted or were called off before those that are made anew.
func leaves(r *reading, m memory, now time.Time) []step {
	var steps []step
	unwanted := r.which(func(i int) bool { return r.listed(i) != nil && !r.isWanted(i) || r.calledOff(i) })
	anew := r.which(func(i int) bool { return r.listed(i) != nil && r.anew(i, m, now) != "" })
	for _, going := range [][]int{unwanted, anew} {
		if len(going) == 0 {
			continue
		}
		slices.SortStableFunc(going, func(a, b int) int {
			cut := func(i int) bool { return r.measured(0) && i != 0 && !r.connected(0, i) }
			return cmp.Or(first(r.learns(a), r.learns(b)), first(cut(a), cut(b)), cmp.Compare(b, a))
		})
		chosen := step{waits: r.leaving(going[0], m, now)}
		for _, i := range going {
			if s, allowed := r.leave(i, m, now); allowed {
				chosen, chosen.waits = s, r.leaving(i, m, now)
				break
			}
		}
		steps = append(steps, chosen)
	}
	return steps
}

func first(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	default:
		return 1
	}
}

// leave removes a member where more than half of the voters that are left serve and stay.
// One that leads hands leadership on first, and goes in a later pass.
func (r *reading) leave(i int, m memory, now time.Time) (step, bool) {
	left := r.which(func(j int) bool { return r.votes(j) && j != i })
	stay, ask, leader := r.others(i), r.voters(i, m, now), r.leader()
	switch {
	case 2*len(stay) <= len(left) || leader < 0:
		return step{}, false
	case !r.isWanted(i) && !r.serves(0) || r.isSpare(i) && !r.sound(0) || r.last(i):
		return step{}, false
	// So of two that are made anew the second waits for the first.
	case r.isWanted(i) && r.votes(i) && !r.every(func(j int) bool { return r.isWanted(j) && j != i }, r.serves):
		return step{}, false
	case leader == i:
		return step{do: moveLeader, of: i, to: ask[0], ask: []int{i}}, true
	}
	return step{do: remove, of: i, ask: ask}, true
}

// isSpare is a voter that is not wanted and has all that member 0 has, which is the only copy in the end.
// One that does not serve helps member 0 in nothing, unless it is the other of two: the quorum of both has just answered.
func (r *reading) isSpare(i int) bool {
	return !r.isWanted(i) && r.votes(i) && (r.serves(i) || len(r.which(r.votes)) == 2)
}

// newcomers puts members on record that are to join, and has the cluster add one that is there.
func newcomers(r *reading, m memory, now time.Time) []step {
	var steps []step
	var fits []int
	waits := ""
	for _, i := range r.which(func(i int) bool { return r.isWanted(i) && r.listed(i) == nil && !r.onRecord(i) }) {
		// A claim at or beyond replicas is a removed member's, and no pod is made on it.
		left := i >= r.replicas() && r.members[i].claim != nil
		switch {
		case left || r.claimGoes(i, m, now):
			waits = cmp.Or(waits, r.stillThere(i))
		case r.away(i, m, now):
			waits = cmp.Or(waits, r.joining(i))
		default:
			fits = append(fits, i)
		}
		if left {
			break
		}
	}
	switch {
	case len(fits) == 0:
		steps = append(steps, step{waits: waits})
	case r.every(r.onRecord, func(i int) bool { return r.joins(i) != nil || r.serves(i) }):
		steps = append(steps, step{do: join, joining: fits, waits: cmp.Or(waits, r.stillThere(fits[0]))})
	default:
		steps = append(steps, step{waits: r.joining(fits[0])})
	}
	waiting := r.which(func(i int) bool { return r.joins(i) != nil && r.listed(i) == nil })
	slices.SortStableFunc(waiting, func(a, b int) int { return m.members[a].asked.Compare(m.members[b].asked) })
	learns := len(r.which(r.learns)) > 0
	ready := slices.IndexFunc(waiting, func(i int) bool { return !learns && r.newest(i) && r.says(i, etcdpage.StateNotListed) })
	switch {
	case ready >= 0:
		i := waiting[ready]
		steps = append(steps, step{do: addLearner, of: i, ask: r.voters(-1, m, now), waits: cmp.Or(refusing(r, m, now), r.joining(i))})
	case len(waiting) > 0:
		steps = append(steps, step{waits: r.joining(waiting[0])})
	}
	return steps
}

// recordsWith has the members on record as those that join, and replicas as it has to be for their pods.
func (r *reading) recordsWith(joining []int) (etcd.Records, int) {
	records, formed, replicas := r.records, *r.records.Formed, r.replicas()
	formed.Joins = nil
	for i := range r.members {
		if joins := r.joins(i); joins != nil {
			formed.Joins = append(formed.Joins, *joins)
		} else if slices.Contains(joining, i) {
			formed.Joins = append(formed.Joins, etcd.Join{Name: r.podName(i)})
			replicas = max(replicas, i+1)
		}
	}
	records.Formed = &formed
	return records, replicas
}

// roll takes one voter's pod of an older template at a time.
// One that goes without the budget is on record first, so that it is the same one until it is gone.
func roll(r *reading, m memory, now time.Time) []step {
	var steps []step
	if i := r.ends(m, now); i >= 0 {
		steps = append(steps, r.replaces(i))
	} else if hasty := r.which(func(i int) bool { return r.unbudgeted(i, m, now) }); len(hasty) > 0 {
		slices.SortFunc(hasty, func(a, b int) int { return cmp.Or(first(!r.up(a), !r.up(b)), cmp.Compare(b, a)) })
		records, formed := r.records, *r.records.Formed
		formed.Ends = &etcd.Ending{Name: r.podName(hasty[0]), Pod: r.members[hasty[0]].pod.UID}
		records.Formed = &formed
		return []step{{do: writeRecords, records: records, replicas: r.replicas()}}
	}
	older := r.which(func(i int) bool { return r.outdated(i) && r.counts(i) })
	if len(older) == 0 {
		return steps
	}
	leader := r.leader()
	slices.SortFunc(older, func(a, b int) int { return cmp.Or(first(a != leader, b != leader), cmp.Compare(b, a)) })
	for _, i := range older {
		if r.replaceable(i) && (!r.full() || r.grows(i)) && r.spared(i, m, now) {
			return append(steps, step{do: evictPod, of: i, waits: cmp.Or(r.refused(i, m, now), r.pod(i)+" is of an older template, and is to be evicted")})
		}
	}
	return append(steps, step{waits: r.rolling(older[0])})
}

// spared says that the others serve without the voter: each has done so for a while, and is connected to each other.
// Where nobody answers, the while has to do.
// A listed member that is not wanted goes first, since the quorum may need it while the pod is away.
// Of three voters a pod that is not Ready goes before it: the other two serve, and the member may wait for just this pod.
// A voter whose claim is gone has to be mended first, since its next pod would bring no data.
func (r *reading) spared(i int, m memory, now time.Time) bool {
	if r.quorum != nil && r.leader() < 0 || r.quorum == nil && !lasts(m.unanswered, silence, now) {
		return false
	}
	others := r.which(func(j int) bool { return r.counts(j) && j != i })
	goesFirst := len(others) > 1 && !podstatus.Ready(r.members[i].pod)
	return !r.ending() && r.up(i) && r.every(r.counts, func(j int) bool { return r.unclaimed(j) == "" }) && r.every(r.isWanted, r.up) && (goesFirst || r.every(func(j int) bool { return r.listed(j) != nil }, r.isWanted)) && !slices.ContainsFunc(others, func(a int) bool {
		return !lasts(m.members[a].served, settled, now) ||
			r.quorum != nil && slices.ContainsFunc(others, func(b int) bool { return a != b && !r.connected(a, b) })
	})
}

// offRecord is for a cluster that answers and is not on record.
func offRecord(r *reading, m memory, now time.Time) []step {
	records, from, cluster := r.records, etcd.FromFound, r.quorum.cluster
	switch start := records.Seeding; {
	case r.unanswered() && r.late(0, m, now):
		return []step{r.replaces(0)}
	// On a volume that is emptied before the notes hold the word, the word would begin the cluster again.
	case r.unanswered():
		return nil
	case start != nil:
		word := r.madeBy(start, cluster)
		if word == "" {
			return nil
		}
		from = start.From
		records.Says = &etcd.Says{Started: &etcd.Started{Cluster: cluster, From: start.From, Member: start.Member, Word: word}}
		records.Seeding = nil
	case records.Formed != nil:
		return nil
	}
	// By the mark no later pass takes the volume for one that never held data.
	if unmarked := r.unmarked(); len(unmarked) > 0 {
		return []step{{do: markClaim, of: unmarked[0]}}
	}
	// Without a record the pods were counted by their claims, and a listed member can have lost its own.
	replicas := max(r.replicas(), r.least())
	formed := r.follows(etcd.Formed{Cluster: cluster, From: from}, replicas, m, now)
	if minor, ok := versions.Minor(r.quorum.version); ok {
		formed.Minor = minor
	}
	records.Formed = &formed
	if records.Born == nil {
		records.Born = &cluster
	}
	return []step{{do: writeRecords, records: records, replicas: replicas}}
}

// unanswered is for a pass in which no cluster answers.
func unanswered(r *reading, m memory, now time.Time) []step {
	start := r.records.Seeding
	// A tenant that has lived never begins again by itself, whatever its volume shows.
	lived := r.records.Formed != nil || r.records.Born != nil
	if !lived && start == nil && r.begins() {
		records := r.records
		records.Seeding = &etcd.Seeding{From: r.birth.From, Member: r.podName(0), Words: []string{r.fresh}}
		return []step{{do: writeRecords, records: records, replicas: r.replicas()}}
	}
	var steps []step
	only := r.only()
	if only >= 0 && r.late(only, m, now) {
		steps = append(steps, r.replaces(only))
	}
	if !lived && start != nil {
		return append(steps, seed(r, *start, m, now)...)
	}
	for i := range r.members {
		// A quorum that is away for a moment costs a learner nothing.
		if word, joins := r.members[i].word, r.joins(i); word != nil &&
			(word.From != etcdpage.FromCluster || joins == nil || joins.ID == 0 || word.Source != joins.ID.String()) {
			return append(steps, step{do: takeWordOff, of: i})
		}
	}
	if formed := r.records.Formed; formed != nil {
		if formed.Ends != nil && r.ends(m, now) < 0 {
			records, without := r.records, *formed
			without.Ends, records.Formed = nil, &without
			return append(steps, step{do: writeRecords, records: records, replicas: r.replicas()})
		}
		if only < 0 {
			return append(steps, roll(r, m, now)...)
		}
	}
	left := r.which(func(i int) bool { return i >= r.replicas() && r.claimStays(i) })
	if r.records.Formed == nil && !r.begins() && len(left) > 0 && lasts(m.unanswered, silence, now) {
		return append(steps, step{do: writeRecords, records: r.records, replicas: left[len(left)-1] + 1})
	}
	return steps
}

// only is the one member that can vote, and -1 where there can be more.
func (r *reading) only() int {
	votes := []int{0}
	if r.records.Formed != nil {
		votes = r.which(func(i int) bool { return r.onRecord(i) && r.joins(i) == nil })
	} else if r.records.Seeding == nil {
		votes = append(votes, r.which(func(i int) bool { return i > 0 && r.members[i].claim != nil })...)
	}
	if len(votes) != 1 {
		return -1
	}
	return votes[0]
}

// seed is a step of a start, in which every word goes on record before it goes on the pod, and so does the pod that is told to go.
func seed(r *reading, start etcd.Seeding, m memory, now time.Time) []step {
	record := func(start etcd.Seeding) []step {
		records := r.records
		records.Seeding = &start
		return []step{{do: writeRecords, records: records, replicas: r.replicas()}}
	}
	pod, word := r.members[0].pod, r.members[0].word
	begun, newest := r.begun(&start), start.Words[len(start.Words)-1]
	due := cmp.Or(begun, newest)
	empty, tries := r.says(0, etcdpage.StateNoData), r.says(0, etcdpage.StateTried)
	switch carries := word != nil && word.ID == due; {
	// The pod that was told to go may have begun the word's cluster, of which the volume shows nothing now.
	case start.Go != "" && (empty || tries && start.Go != pod.UID):
		start.Words, start.Go = append(slices.Clone(start.Words), r.fresh), ""
		return record(start)
	// An operator that was behind may have put another word on the pod, and beside data the helper obeys only the word that made it.
	case (empty || tries || begun != "") && r.live(0) && !carries:
		return []step{{do: writeWord, word: etcdpage.Word{ID: due, From: start.From}}}
	// A cluster that begins on a claim that is marked for deletion would go with its pod.
	case start.Go == "" && r.tried(newest) && r.claimStays(0):
		start.Go = pod.UID
		return record(start)
	case carries && !word.Go && start.Go == pod.UID && r.tried(newest) && r.claimStays(0):
		return []step{{do: writeWord, word: etcdpage.Word{ID: newest, From: start.From, Go: true}}}
	case carries && r.unseen(0, m, now) && (!word.Go || r.claimStays(0)):
		return []step{r.sayAgain(0)}
	}
	return nil
}

// unseen is a word that the page has not shown for a while, and that may be written once more.
func (r *reading) unseen(i int, m memory, now time.Time) bool {
	word := r.members[i].word
	return word != nil && lasts(m.members[i].unshown, unshown, now) && word.Again < rewrites
}

func (r *reading) sayAgain(i int) step {
	word := *r.members[i].word
	word.Again++
	return step{do: writeWord, of: i, word: word}
}

// again is when the next pass comes by itself.
func again(r *reading, changed bool, m memory, now time.Time) time.Duration {
	formed := r.records.Formed
	if changed || r.records.Seeding != nil || formed != nil && (len(formed.Joins) > 0 || formed.Ends != nil) || r.ending() ||
		slices.ContainsFunc(r.members[:], func(m member) bool { return m.word != nil }) {
		return time.Second
	}
	left := func(since time.Time, d time.Duration) time.Duration {
		if since.IsZero() {
			return 0
		}
		return max(0, d-now.Sub(since))
	}
	soonest := time.Minute
	older := r.which(r.outdated)
	for i := range r.members {
		soonest = consistency.Soonest(soonest, left(m.members[i].unready, unreachable), left(m.members[i].volumeGone, vanished))
		if pod := r.members[i].pod; pod != nil && pod.Spec.NodeName == "" {
			soonest = consistency.Soonest(soonest, left(pod.CreationTimestamp.Time, vanished))
		}
		if slices.Contains(older, i) {
			soonest = consistency.Soonest(soonest, left(m.unanswered, silence), left(m.members[i].seen, silence), left(m.members[i].idle, unserving))
		}
		if len(older) > 0 && len(r.which(r.counts)) > 1 {
			soonest = consistency.Soonest(soonest, left(m.members[i].served, settled))
		}
	}
	return soonest
}
