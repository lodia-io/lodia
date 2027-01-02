// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"reflect"
	"slices"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/podstatus"
)

const (
	// silence is how long nobody has answered before that counts.
	silence = time.Minute
	// The kubelet can lose a change of the word's file, and looks again a minute later.
	// So a word that the page has not shown for unshown is written again, which changes the pod.
	unshown  = 5 * time.Second
	rewrites = 5
	// A voter leaves its pod only once each other one has served for settled.
	settled = 45 * time.Second
	// unconnected is how long two voters may be without a connection, or refuse a newcomer, before a person is told.
	unconnected = 2 * time.Minute
	alone       = 5 * time.Minute
	// A learner that does not hold all goes once it has been sent no whole database for catchUp, and after longest in any case.
	catchUp = 10 * time.Minute
	longest = time.Hour
	// A volume may be unwritable for a moment after it was made.
	unwritten = 10 * time.Minute
	// One answer can be late, and an election takes the readiness from every pod for a second.
	unserving = 10 * time.Second
	// expiring is how long before its certificates end a pod goes, in the last half of it whoever serves.
	expiring = 10 * time.Minute
	// unreachable is how long a Node is not Ready before its member is made anew, as long as Kubernetes leaves a pod there.
	unreachable = 5 * time.Minute
	// vanished is how long a volume is gone, or a pod has had no node, before its member is made anew.
	vanished = time.Minute
	// listing is how old the list of the Nodes may be.
	listing = time.Minute
	// denied is how long an eviction is refused before a person is told.
	denied = 10 * time.Minute

	holdsData = "true"
)

// reading is what a pass has read.
type reading struct {
	cp      *lodiav1alpha1.ControlPlane
	set     *appsv1.StatefulSet
	birth   *etcd.Birth
	wanted  int
	records etcd.Records
	members [etcd.MostMembers]member
	// fresh is an ID that no word has had.
	fresh string
	// quorum is nil where no cluster answers, and torn says that two do of which neither is on record.
	quorum *quorum
	torn   bool
	// nodes are the cluster's, and nil where no row asks for them or nobody gave them.
	nodes []node
}

// member is what there is of one ordinal.
type member struct {
	// pod, word and claim are nil where there is none.
	pod   *corev1.Pod
	word  *etcdpage.Word
	claim *corev1.PersistentVolumeClaim
	// page is nil where unpaged says why, and answer where unasked does.
	page    *etcdpage.Page
	unpaged error
	answer  *etcd.Answer
	unasked error
	// held is the revision that a learner gave by itself after the quorum's was read, and 0 where it gave none.
	held int64

	node nodeState
	// volume and class are the claim's, and each is nil where no row asks for it or it could not be read.
	volume *corev1.PersistentVolume
	class  *storagev1.StorageClass
	// unbacked says that the API server has no such volume as the claim names.
	unbacked bool
	// expires is when the first certificate ends of a pod of an older template, and zero where that is not known.
	expires time.Time
}

// quorum is a cluster as a voter that serves it lists it.
type quorum struct {
	cluster etcdpage.ID
	version string
	// members are nil where the cluster lists none.
	members  [etcd.MostMembers]*etcd.Listed
	revision int64
	alarms   []etcd.Alarm
	// stray is a listed address that is no pod's of the StatefulSet.
	stray string
}

func (r *reading) podName(i int) string { return contract.EtcdPodName(r.cp.Name, i) }

func (r *reading) claimName(i int) string { return contract.EtcdClaimName(r.cp.Name, i) }

func (r *reading) peerURL(i int) string {
	return etcd.PeerURL(r.cp.Namespace, r.cp.Name, r.podName(i))
}

// look finds the cluster that answers, which has to be done once before a reading is asked.
func (r *reading) look() {
	var others []*quorum
	r.quorum, r.torn = nil, false
	for i := range r.members {
		q := r.servedBy(i)
		switch {
		case q == nil:
		case r.records.Formed != nil && r.records.Formed.Cluster == q.cluster:
			r.quorum = q
			return
		case !slices.ContainsFunc(others, func(other *quorum) bool { return other.cluster == q.cluster }):
			others = append(others, q)
		}
	}
	r.torn = len(others) > 1
	if len(others) == 1 {
		r.quorum = others[0]
	}
}

// servedBy is nil for a member that does not serve, and for one that the cluster does not list as a voter at its pod's address.
func (r *reading) servedBy(i int) *quorum {
	answer := r.members[i].answer
	if answer == nil || answer.NotRead != nil {
		return nil
	}
	q := &quorum{cluster: answer.Cluster, version: answer.Version, revision: answer.Revision, alarms: answer.Alarms}
	for _, listed := range answer.Members {
		at := -1
		for j := range r.members {
			if slices.Contains(listed.PeerURLs, r.peerURL(j)) {
				at = j
			}
		}
		if at < 0 {
			q.stray = strings.Join(listed.PeerURLs, ",")
			continue
		}
		q.members[at] = &listed
	}
	if own := q.members[i]; q.stray == "" && (own == nil || own.ID != answer.Member || own.Learner) {
		return nil
	}
	return q
}

// answered says that the cluster on record answers.
func (r *reading) answered() bool {
	return r.quorum != nil && r.records.Formed != nil && r.quorum.cluster == r.records.Formed.Cluster
}

func (r *reading) listed(i int) *etcd.Listed {
	if r.quorum == nil {
		return nil
	}
	return r.quorum.members[i]
}

func (r *reading) votes(i int) bool {
	listed := r.listed(i)
	return listed != nil && !listed.Learner
}

func (r *reading) learns(i int) bool {
	listed := r.listed(i)
	return listed != nil && listed.Learner
}

// neverRan says that the list has a learner at the pod's address that no etcd has been yet.
func (r *reading) neverRan(i int) bool {
	return r.learns(i) && r.listed(i).Name == ""
}

// answers says that the pod's own etcd is the member that the cluster lists at its address.
func (r *reading) answers(i int) bool {
	listed, answer := r.listed(i), r.members[i].answer
	return listed != nil && answer != nil && answer.Cluster == r.quorum.cluster && answer.Member == listed.ID
}

func (r *reading) serves(i int) bool {
	return r.votes(i) && r.answers(i) && r.members[i].answer.NotRead == nil
}

// stays says that the member serves and goes on doing so: an etcd answers for 13.5 s more in a pod that ends.
func (r *reading) stays(i int) bool { return r.serves(i) && r.live(i) }

// others are the voters that stay without the member.
func (r *reading) others(without int) []int {
	return r.which(func(i int) bool { return r.stays(i) && i != without })
}

// calledOff is a learner whose add landed after replicas had lost its pod.
func (r *reading) calledOff(i int) bool { return r.learns(i) && i >= r.replicas() }

// removed says that the pod runs a member that the cluster has removed.
func (r *reading) removed(i int) bool {
	answer := r.members[i].answer
	return r.quorum != nil && answer != nil && answer.Cluster == r.quorum.cluster && !r.answers(i)
}

func (r *reading) says(i int, state etcdpage.State) bool {
	return r.members[i].page != nil && r.members[i].page.State == state
}

// holds says that a learner has all that the quorum had before it was asked, which etcd's yes to a promotion does not say
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L1567-L1612).
func (r *reading) holds(i int) bool {
	return r.learns(i) && r.answers(i) && r.quorum.revision > 0 && r.members[i].held >= r.quorum.revision
}

// connected says that the voter i holds a connection to the member j, by its own count.
func (r *reading) connected(i, j int) bool {
	return r.measured(i) && r.listed(j) != nil && slices.Contains(r.members[i].answer.Connected, r.listed(j).ID)
}

func (r *reading) measured(i int) bool {
	return r.serves(i) && r.members[i].answer.Unmeasured == nil
}

// leader is the one that each voter that serves names, and -1 where they name none or two.
func (r *reading) leader() int {
	leads := -1
	for i := range r.members {
		if !r.serves(i) {
			continue
		}
		at := slices.IndexFunc(r.quorum.members[:], func(m *etcd.Listed) bool { return m != nil && m.ID == r.members[i].answer.Leader })
		if at < 0 || leads >= 0 && leads != at {
			return -1
		}
		leads = at
	}
	return leads
}

func (r *reading) isWanted(i int) bool { return i < r.wanted }

func (r *reading) replicas() int { return int(ptr.Deref(r.set.Spec.Replicas, 1)) }

func (r *reading) joins(i int) *etcd.Join {
	if r.records.Formed == nil {
		return nil
	}
	at := slices.IndexFunc(r.records.Formed.Joins, func(j etcd.Join) bool { return j.Name == r.podName(i) })
	if at < 0 {
		return nil
	}
	return &r.records.Formed.Joins[at]
}

func (r *reading) onRecord(i int) bool {
	return r.records.Formed != nil && (r.joins(i) != nil ||
		slices.ContainsFunc(r.records.Formed.Voters, func(v etcd.Voter) bool { return v.Name == r.podName(i) }))
}

// every says that each ordinal which one holds for meets the other, too.
func (r *reading) every(of, meets func(int) bool) bool {
	return len(r.which(func(i int) bool { return of(i) && !meets(i) })) == 0
}

// which are the ordinals that it holds for, the lowest first.
func (r *reading) which(holds func(int) bool) []int {
	var found []int
	for i := range r.members {
		if holds(i) {
			found = append(found, i)
		}
	}
	return found
}

// live is a pod that is not ending.
func (r *reading) live(i int) bool {
	pod := r.members[i].pod
	return pod != nil && pod.DeletionTimestamp.IsZero()
}

func (r *reading) ending() bool {
	return slices.ContainsFunc(r.members[:], func(m member) bool { return m.pod != nil && !m.pod.DeletionTimestamp.IsZero() })
}

// unmarked are the members that answer and whose claims do not say that they have held data.
func (r *reading) unmarked() []int {
	return r.which(func(i int) bool { return r.members[i].claim != nil && !r.heldData(i) && r.answers(i) })
}

func (r *reading) claimEnds(i int) bool {
	claim := r.members[i].claim
	return claim != nil && !claim.DeletionTimestamp.IsZero()
}

func (r *reading) claimStays(i int) bool {
	return r.members[i].claim != nil && !r.claimEnds(i)
}

// volumeGone goes by the claim's phase, too, which its controller changes where the PersistentVolume is gone
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/volume/persistentvolume/pv_controller.go#L494-L515).
func (r *reading) volumeGone(i int) bool {
	claim := r.members[i].claim
	return claim != nil && (claim.Status.Phase == corev1.ClaimLost || r.members[i].unbacked)
}

// bare is what the member misses of its claim and its volume, and empty where nobody knows of any.
func (r *reading) bare(i int) string {
	switch {
	case r.members[i].claim == nil:
		return "its PersistentVolumeClaim is gone"
	case r.claimEnds(i):
		return string(claimEnding)
	case r.volumeGone(i):
		return string(volumeLost)
	}
	return ""
}

// unkept is why the member is not known to have its data on a volume that stays, and empty where it has.
func (r *reading) unkept(i int) string {
	volume := r.members[i].volume
	switch why := r.bare(i); {
	case why != "":
		return why
	case volume == nil:
		return "its PersistentVolume cannot be read"
	case !volume.DeletionTimestamp.IsZero():
		return "its PersistentVolume is marked for deletion"
	}
	return ""
}

// last is a voter that may have the last volume with the tenant's data, since no other that stays is known to have one.
// Those whose volumes are all gone still leave one after another, and each comes back with a copy on a new one.
func (r *reading) last(i int) bool {
	return r.votes(i) && r.bare(i) == "" && !slices.ContainsFunc(r.others(i), func(j int) bool { return r.unkept(j) == "" })
}

// missing is what the member misses of its claim, its volume and its pod, and empty where each is there and stays.
func (r *reading) missing(i int) string {
	if why := r.bare(i); why != "" {
		return why
	}
	switch {
	case r.members[i].pod == nil:
		return "it is not there"
	case !r.live(i):
		return "it is ending"
	}
	return ""
}

// unsound is what keeps a member from being sound, which one is that misses nothing and whose pod is Ready.
// No restart of the operator and no failed read makes a member sound: a volume is read only for a pod without a Node, which is not Ready.
func (r *reading) unsound(i int) string {
	if why := r.missing(i); why != "" || podstatus.Ready(r.members[i].pod) {
		return why
	}
	if r.unnoted(i) {
		return "its helper cannot write its note: " + apistatus.Line(r.members[i].page.Failed)
	}
	return "it is not Ready"
}

func (r *reading) sound(i int) bool { return r.unsound(i) == "" }

// begins says that the StatefulSet may begin an empty cluster.
// Its create can land late, beside the claims of another that stood meanwhile and was lost.
func (r *reading) begins() bool { return r.birth != nil && len(r.which(r.heldData)) == 0 }

func (r *reading) heldData(i int) bool {
	claim := r.members[i].claim
	return claim != nil && claim.Annotations[lodiav1alpha1.EtcdDataAnnotation] == holdsData
}

// ready says that the container of etcd is, as the API server has it, which stays so on a Node that is silent.
func (r *reading) ready(i int) bool {
	pod := r.members[i].pod
	return pod != nil && slices.ContainsFunc(pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool { return c.Name == etcd.ContainerName && c.Ready })
}

// counts says that the member votes, by the record where nobody answers.
func (r *reading) counts(i int) bool {
	if r.quorum != nil {
		return r.votes(i)
	}
	return r.onRecord(i) && r.joins(i) == nil
}

// up says that the member serves, by its pod's state where nobody answers.
func (r *reading) up(i int) bool {
	if r.quorum != nil {
		return r.serves(i)
	}
	return r.counts(i) && r.ready(i) && r.members[i].node == nodeReady
}

// idle is a member that serves nobody, by its etcd and by its pod's state.
func (r *reading) idle(i int) bool { return !r.serves(i) && !r.ready(i) }

// mute is a pod that neither answers nor is ready.
func (r *reading) mute(i int) bool {
	return r.live(i) && r.members[i].page == nil && r.members[i].answer == nil && !r.ready(i)
}

// full says that the cluster takes no write, by the ControlPlane or by its own list of the alarms.
func (r *reading) full() bool {
	ready := meta.FindStatusCondition(r.cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	return ready != nil && ready.Reason == lodiav1alpha1.ReasonSpaceExceeded ||
		r.quorum != nil && slices.ContainsFunc(r.quorum.alarms, func(a etcd.Alarm) bool { return a.Type == etcdserverpb.AlarmType_NOSPACE.String() })
}

// grows says that the newest template gives the pod's etcd a larger quota.
func (r *reading) grows(i int) bool {
	next, now := etcd.Quota(r.set), etcd.QuotaOf(r.members[i].pod.Spec)
	return next != nil && now != nil && next.Cmp(*now) > 0
}

// observed says that the StatefulSet controller has seen the newest template, so that its status names that one's revision.
func (r *reading) observed() bool {
	return r.set.Status.ObservedGeneration == r.set.Generation
}

func (r *reading) newest(i int) bool {
	return r.observed() && r.live(i) && r.members[i].pod.Labels[appsv1.ControllerRevisionHashLabelKey] == r.set.Status.UpdateRevision
}

// outdated is a pod that a newer template is for, of a member that misses nothing: else its data would go with the pod.
func (r *reading) outdated(i int) bool { return r.observed() && r.missing(i) == "" && !r.newest(i) }

// replaceable is an outdated pod whose Node is known to be Ready, since nobody else there ends it or starts the next.
// One that has no Node waits for nobody.
func (r *reading) replaceable(i int) bool { return r.outdated(i) && r.astray(i) == "" }

// reckoned is the cluster that a word of the start makes, which the first member alone begins.
func (r *reading) reckoned(word string) etcdpage.ID {
	return etcdpage.Word{ID: word}.Cluster(string(r.cp.UID), r.peerURL(0))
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
	return r.says(0, etcdpage.StateRuns) && r.members[0].page.Cluster != nil && *r.members[0].page.Cluster == cluster
}

// unnoted says that the helper could not write a note, beside an etcd that runs.
func (r *reading) unnoted(i int) bool {
	return r.says(i, etcdpage.StateRuns) && r.members[i].page.Cluster == nil && r.members[i].page.Failed != ""
}

// begun is the word of the start that made the data beside which the helper starts nothing, and empty where none did.
func (r *reading) begun(start *etcd.Seeding) string {
	if !r.says(0, etcdpage.StateFailed) || r.members[0].page.Cluster == nil {
		return ""
	}
	return r.madeBy(start, *r.members[0].page.Cluster)
}

// tried says that the member has tried the word, with the cluster that would go on record.
func (r *reading) tried(word string) bool {
	page := r.members[0].page
	return r.says(0, etcdpage.StateTried) && page.Word == word && page.Tried != nil && page.Tried.Cluster == r.reckoned(word)
}

func (r *reading) shown(i int) bool {
	m := r.members[i]
	return m.page.Word == m.word.ID && (!m.word.Go || m.page.State != etcdpage.StateTried)
}

// unanswered says that no cluster answers, or one that the start makes and that the page does not name.
func (r *reading) unanswered() bool {
	return !r.torn && (r.quorum == nil || r.madeBy(r.records.Seeding, r.quorum.cluster) != "" && !r.noted(r.quorum.cluster))
}

// memory is since when something has held, in every pass.
// A zero time is of what does not hold.
type memory struct {
	unanswered time.Time
	// refused is of a newcomer that every voter has refused as unhealthy.
	refused time.Time
	// apart is of two voters without a connection, the lower ordinal first.
	apart   [etcd.MostMembers][etcd.MostMembers]time.Time
	members [etcd.MostMembers]remembered
}

type remembered struct {
	pod types.UID
	// seen is of the pod, unshown of the word that it carries, served of a voter, and alone of one that answers only itself.
	seen, unshown, served, alone time.Time
	// idle is of one that serves nobody, mute of a pod that neither answers nor is ready, and unready of its Node.
	idle, mute, unready time.Time
	// volumeGone is of its claim's PersistentVolume.
	volumeGone time.Time
	// denied is the first refusal of its eviction, and denial the last one's words.
	denied time.Time
	denial string
	// word is the text that unshown is of.
	word string
	// fed is the last pass in which the leader was sending the learner a whole database, or the first that saw a learner.
	fed time.Time
	// asked is when the cluster was last asked to take the member.
	asked time.Time
}

func (m memory) after(r *reading, now time.Time) memory {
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
	if len(r.which(func(i int) bool { return r.joins(i) != nil && r.listed(i) == nil })) == 0 {
		m.refused = time.Time{}
	}
	leader := r.leader()
	for i := range r.members {
		read, of := r.members[i], &m.members[i]
		if read.pod == nil {
			*of = remembered{asked: of.asked}
		} else if of.pod != read.pod.UID {
			*of = remembered{pod: read.pod.UID, seen: now, asked: of.asked}
		}
		if read.pod != nil {
			if text := read.pod.Annotations[lodiav1alpha1.EtcdStartAnnotation]; of.word != text {
				of.word, of.unshown = text, time.Time{}
			}
		}
		of.unshown = since(of.unshown, read.word != nil && read.page != nil && !r.shown(i))
		of.served = since(of.served, r.up(i))
		of.alone = since(of.alone, r.votes(i) && r.answers(i) && !r.serves(i))
		of.idle = since(of.idle, r.idle(i))
		of.mute = since(of.mute, r.mute(i))
		of.unready = since(of.unready, r.unready(i))
		of.volumeGone = since(of.volumeGone, r.volumeGone(i))
		if !r.outdated(i) {
			of.denied, of.denial = time.Time{}, ""
		}
		switch {
		case !r.learns(i):
			of.fed = time.Time{}
		case of.fed.IsZero() || leader >= 0 && r.measured(leader) && slices.Contains(r.members[leader].answer.Sends, r.listed(i).ID):
			of.fed = now
		}
		for j := i + 1; j < len(r.members); j++ {
			m.apart[i][j] = since(m.apart[i][j], r.measured(i) && r.measured(j) && !r.connected(i, j) && !r.connected(j, i))
		}
	}
	return m
}

// late is a pod of an older template that had its time to answer.
// The newer one may be what lets the operator in, what lets the notes be written or what ends the start.
func (r *reading) late(i int, m memory, now time.Time) bool {
	return r.replaceable(i) && lasts(m.unanswered, silence, now) && lasts(m.members[i].seen, silence, now)
}

// lasts says that what has held since a time has held for d.
func lasts(since time.Time, d time.Duration, now time.Time) bool {
	return !since.IsZero() && now.Sub(since) >= d
}

// follows is the record as etcd's list has it, beside these replicas.
func (r *reading) follows(formed etcd.Formed, replicas int, m memory, now time.Time) etcd.Formed {
	formed.Voters, formed.Joins = nil, nil
	for i := range r.members {
		listed, joins := r.listed(i), r.joins(i)
		switch {
		case r.votes(i):
			formed.Voters = append(formed.Voters, etcd.Voter{Name: r.podName(i), ID: listed.ID})
		case listed != nil && i >= replicas:
		case listed != nil && joins != nil && joins.ID == listed.ID:
			formed.Joins = append(formed.Joins, *joins)
		case listed != nil:
			formed.Joins = append(formed.Joins, etcd.Join{Name: r.podName(i), ID: listed.ID, Added: now.UTC().Truncate(time.Second)})
		case joins != nil && r.isWanted(i) && !r.claimGoes(i, m, now):
			formed.Joins = append(formed.Joins, etcd.Join{Name: r.podName(i)})
		}
	}
	if r.ends(m, now) < 0 {
		formed.Ends = nil
	}
	return formed
}

// ends is the member whose pod the record has as the one that goes without the budget, and -1 where no row asks for that pod any more.
func (r *reading) ends(m memory, now time.Time) int {
	if r.records.Formed == nil || r.records.Formed.Ends == nil {
		return -1
	}
	for i := range r.members {
		if r.unbudgeted(i, m, now) && r.members[i].pod.UID == r.records.Formed.Ends.Pod {
			return i
		}
	}
	return -1
}

// unbudgeted is a voter's pod of an older template that goes without the budget, since the newer one may be what mends it.
// The voter serves nobody beside others that do, or its certificates are about to end.
// The certificates of all end together, so while there is time the next pod waits for the one before.
// Where nobody answers, a pod that is mute waits for no other.
func (r *reading) unbudgeted(i int, m memory, now time.Time) bool {
	voters := r.which(r.counts)
	switch {
	case !r.replaceable(i) || !r.counts(i):
		return false
	case r.quorum == nil && r.mute(i) && lasts(m.members[i].mute, silence, now):
		return true
	case r.ending() || r.quorum == nil && !lasts(m.unanswered, silence, now):
		return false
	}
	suffice := 2*len(r.which(func(j int) bool { return r.up(j) && j != i })) > len(voters)
	expires := func(within time.Duration) bool {
		return !r.members[i].expires.IsZero() && r.members[i].expires.Sub(now) <= within
	}
	return suffice && (r.idle(i) && lasts(m.members[i].idle, unserving, now) || expires(expiring)) || expires(expiring/2)
}

// least is how many pods the StatefulSet has at least, beside a record that follows the list and so names no other member.
func (r *reading) least() int {
	most := r.which(func(i int) bool { return r.isWanted(i) || r.listed(i) != nil })
	return most[len(most)-1] + 1
}

// reason is why a wanted member is made anew beside the others, and empty where it is not.
type reason string

const (
	claimEnding reason = "its PersistentVolumeClaim is marked for deletion"
	unwritable  reason = "its volume cannot be written"
	dataLost    reason = "its data is lost"
	behind      reason = "its etcd does not catch up"
	nodeLost    reason = "its Node has not been Ready for 5m"
	nodeGone    reason = "its volume is bound to a Node that is gone"
	volumeLost  reason = "its PersistentVolume is gone"
)

func (r *reading) anew(i int, m memory, now time.Time) reason {
	switch joins := r.joins(i); {
	case !r.isWanted(i):
	case r.claimEnds(i):
		return claimEnding
	case r.unwritable(i, now):
		return unwritable
	case r.bereft(i, m, now) != "" && r.taken(i):
		return r.bereft(i, m, now)
	case r.listed(i) != nil && r.says(i, etcdpage.StateDataLost):
		return dataLost
	case r.learns(i) && !r.holds(i) && joins != nil && joins.ID == r.listed(i).ID &&
		(lasts(joins.Added, longest, now) || lasts(joins.Added, catchUp, now) && lasts(m.members[i].fed, catchUp, now)):
		return behind
	}
	return ""
}

func (r *reading) claimGoes(i int, m memory, now time.Time) bool {
	return slices.Contains([]reason{claimEnding, unwritable, nodeLost, nodeGone, volumeLost}, r.anew(i, m, now))
}

// unwritable is a volume that shows nothing and that its helper cannot write.
func (r *reading) unwritable(i int, now time.Time) bool {
	return r.says(i, etcdpage.StateUnwritable) && r.claimStays(i) && lasts(r.members[i].claim.CreationTimestamp.Time, unwritten, now)
}

// toldToGo says that the cluster of the start can be on the member's volume, whatever that one shows now.
func (r *reading) toldToGo(i int) bool {
	start := r.records.Seeding
	return start != nil && start.Go != "" && start.Member == r.podName(i)
}

// reclaims says that the claim goes, since etcd's list and the record have both lost its member.
// Where nobody answers or no cluster is on record, it goes only for a volume that shows nothing and can hold no data.
func (r *reading) reclaims(i int, m memory, now time.Time) bool {
	switch {
	case !r.claimStays(i) || r.listed(i) != nil || r.onRecord(i) || r.withheld(i):
		return false
	case r.answered():
		return i >= r.replicas() || r.claimGoes(i, m, now)
	default:
		return r.unheld() && r.isWanted(i) && !r.heldData(i) && !r.toldToGo(i) && r.unwritable(i, now)
	}
}

// withheld is the claim of a member that is not wanted and has left, beside a member 0 that is not sound: what it has may be the last copy.
func (r *reading) withheld(i int) bool {
	return r.answered() && !r.isWanted(i) && r.claimStays(i) && r.listed(i) == nil && !r.onRecord(i) && !r.sound(0)
}

// unheld says that no cluster on record stands beside another that answers.
func (r *reading) unheld() bool {
	return !r.torn && (r.quorum == nil || r.records.Formed == nil)
}

// outlived is a pod whose claim is marked for deletion and whose member etcd's list and the record have both lost.
// One that is ending already goes by force where nobody is left to end it.
// Where nobody answers it is so only for a volume that shows nothing and is not known to have held data.
// Without a start only one that cannot be written counts.
func (r *reading) outlived(i int, m memory, now time.Time) bool {
	switch {
	case r.members[i].pod == nil || !r.live(i) && !r.cutOff(i, m, now) || !r.claimEnds(i) || r.listed(i) != nil || r.onRecord(i):
		return false
	case r.answered():
		return true
	default:
		return r.unheld() && r.isWanted(i) && !r.heldData(i) && r.showsNothing(i) && (r.records.Seeding != nil || r.says(i, etcdpage.StateUnwritable))
	}
}

func (r *reading) showsNothing(i int) bool {
	return r.says(i, etcdpage.StateUnwritable) || r.says(i, etcdpage.StateNoData) || r.says(i, etcdpage.StateTried)
}

func equal(a, b etcd.Formed) bool { return reflect.DeepEqual(a, b) }
