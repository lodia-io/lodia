// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/duration"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/versions"
)

const (
	// maxToken is status.maintenance.lastHandled's MaxLength.
	maxToken = 256

	fleetRequeue = 30 * time.Second
)

// maintenance is what a pass grants, and how the change in the tenant's slot stands, as the pass leaves them
// (docs/decisions/release-by-grant.md).
type maintenance struct {
	revision          string
	scheduleTime      *metav1.Time
	lastHandled       string
	settlingStartTime *metav1.Time
	slotAcquireTime   *metav1.Time
	takesSlot         bool
	// Each is Progressing's message for a reason of its own.
	unsupported, zone, failed, maintaining string
	// waiting is Progressing itself while a change waits its turn, or ends its message where another reason comes first.
	waiting *metav1.Condition
	// note ends Progressing's message, whatever its reason.
	note    string
	requeue time.Duration
}

// member is another tenant that holds a slot of the fleet, or waits for one.
type member struct {
	slot bool
	key  queueKey
}

type queueKey struct {
	scheduleTime    time.Time
	namespace, name string
}

func (k queueKey) before(other queueKey) bool {
	switch {
	case !k.scheduleTime.Equal(other.scheduleTime):
		return k.scheduleTime.Before(other.scheduleTime)
	case k.namespace != other.namespace:
		return k.namespace < other.namespace
	}
	return k.name < other.name
}

func fleetOf(cps []lodiav1alpha1.ControlPlane, cp *lodiav1alpha1.ControlPlane, now time.Time) []member {
	var fleet []member
	for i := range cps {
		other := &cps[i]
		if other.Namespace == cp.Namespace && other.Name == cp.Name || !other.DeletionTimestamp.IsZero() {
			continue
		}
		key := queueKey{namespace: other.Namespace, name: other.Name}
		switch s := scheduledOf(other); {
		// A paused one as well, so that unpausing it never takes the fleet past its limit.
		case slotOf(other) != nil:
			fleet = append(fleet, member{slot: true, key: key})
		case ptr.Deref(other.Spec.Paused, false):
		// Whatever Progressing says: this wait can sit under a reason that ranks above FleetLimit.
		case s != nil && !s.After(now):
			key.scheduleTime = s.Time
			fleet = append(fleet, member{key: key})
		}
	}
	return fleet
}

// pendingChanges is what the running operator may grant a tenant, by the rules of docs/decisions/release-by-grant.md.
type pendingChanges struct {
	revision bool
	patch    string
	class    lodiav1alpha1.DatastoreClassGeneration
}

func (p pendingChanges) any() bool {
	return p.revision || p.patch != "" || p.class != noClass
}

func (f facts) pending(c change) pendingChanges {
	p := pendingChanges{revision: revisionOf(f.cp) != f.revision, patch: f.patchUpdate(c)}
	if f.class != c.class {
		p.class = f.class
	}
	return p
}

func (p pendingChanges) describe(f facts) string {
	var kinds []string
	if p.revision {
		kinds = append(kinds, "operator revision "+f.revision)
	}
	if p.patch != "" {
		kinds = append(kinds, "Kubernetes "+p.patch)
	}
	if p.class != noClass {
		running := runningClass(f.cp)
		kinds = append(kinds, fmt.Sprintf("DatastoreClass %s generation %s", running.Name, classGeneration(running, p.class)))
	}
	if len(kinds) == 1 {
		return kinds[0] + " waits"
	}
	return strings.Join(kinds[:len(kinds)-1], ", ") + " and " + kinds[len(kinds)-1] + " wait"
}

func (f facts) take(m *maintenance, c *change, p pendingChanges) {
	if p.revision {
		m.revision = f.revision
	}
	if p.patch != "" {
		f.patch(c, p.patch)
	}
	if p.class != noClass {
		c.class = p.class
	}
}

func (f facts) maintain(c *change, ready *metav1.Condition) maintenance {
	cp := f.cp
	granted := revisionOf(cp)
	m := maintenance{revision: granted, lastHandled: lastHandledOf(cp), slotAcquireTime: slotOf(cp)}
	// Rule 1 of docs/decisions/release-by-grant.md.
	token := cp.Annotations[lodiav1alpha1.MaintainRequestedAtAnnotation]
	switch {
	case token == "":
	case utf8.RuneCountInString(token) > maxToken:
		m.note = fmt.Sprintf("%s holds more than %d characters and is not handled", lodiav1alpha1.MaintainRequestedAtAnnotation, maxToken)
		token = ""
	case token == m.lastHandled:
		token = ""
	default:
		m.lastHandled = token
	}
	w, err := windowOf(cp)
	if err != nil {
		m.zone = err.Error()
	}
	if p := f.pending(*c); p.any() {
		f.grant(&m, c, p, w, token != "")
	}
	if m.slotAcquireTime != nil {
		f.settle(&m, *c, ready, granted)
	}
	return m
}

// grant goes by the rules of docs/decisions/release-by-grant.md, in their order.
func (f facts) grant(m *maintenance, c *change, p pendingChanges, w *window, requested bool) {
	cp := f.cp
	// Rule 2.
	if what := f.unrenderable(c.target); what != "" {
		m.unsupported = fmt.Sprintf("operator revision %s runs only %s, and %s is none of them; the ControlPlane stays at revision %s", f.revision, strings.Join(versions.Minors(), ", "), what, m.revision)
		return
	}
	inSlot := m.slotAcquireTime != nil
	// Rule 3.
	if p.revision && (inSlot || requested || f.atOnce(*c)) {
		m.revision, p.revision = f.revision, false
	}
	if p.patch != "" && (inSlot || requested || targetOf(cp) == "") {
		f.patch(c, p.patch)
		p.patch = ""
	}
	if p.class != noClass && (inSlot || requested) {
		c.class, p.class = p.class, noClass
	}
	if !p.any() {
		return
	}
	// Rule 4.
	if c.unsupported != "" || c.failed(f, m.revision, f.retried(m.revision)) != "" {
		return
	}
	// Rule 5.
	// RefusedBeforeHold holds this grant, too: its first write may be refused, and the rest of the release would roll outside the window.
	if p.revision && (f.endpointMoved() || f.issuerStepDue()) && c.failed(f, m.revision, nil) == "" {
		m.revision, p.revision = f.revision, false
		if !p.any() {
			return
		}
	}
	// Rule 6.
	if m.zone != "" {
		return
	}
	if w != nil {
		if open, next := w.state(f.now); !open {
			spec := cp.Spec.Maintenance.TimeWindow
			m.scheduleTime = &metav1.Time{Time: next}
			m.waiting = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForWindow,
				fmt.Sprintf("%s for the maintenance window %s-%s %s, which opens at %s", p.describe(f), spec.Begin, spec.End, w.zone, next.UTC().Format(time.RFC3339)))
			m.requeue = min(next.Sub(f.now), time.Hour)
			return
		}
	}
	// Rule 7.
	if notReady := readyForMaintenance(cp); notReady != nil {
		reason, why := notReady.Reason, notReady.Message
		if notReady.Status == metav1.ConditionUnknown {
			// Ready's Unknown reasons, Reconciling and LatestGenerationNotObserved, say something else under False.
			reason, why = lodiav1alpha1.ReasonWaitingForReady, fmt.Sprintf("Ready is Unknown: %s: %s", notReady.Reason, notReady.Message)
		}
		m.waiting = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, reason, p.describe(f)+" until the ControlPlane is Ready: "+why)
		return
	}
	if stops := stopping(cp, []string{lodiav1alpha1.ReasonProgressDeadlineExceeded}, nil); stops != nil {
		m.waiting = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, stops.Reason, p.describe(f)+" until no rollout is past its deadline: "+named(stops))
		return
	}
	// A roll that begins while a member is away, or between two members of another roll, can take a second one, and the quorum with it
	// (docs/decisions/etcd-druid-assumptions.md).
	// Only a ready member counts as updated, and while the count is unknown a roll may be about to begin.
	// One member alone has no quorum to lose, and the pod of a removed one that cannot end would keep it from counting as updated.
	etcd := f.rollouts[Etcd].Count
	members := ptr.Deref(etcd.DesiredReplicas, 0)
	if members > 1 && ptr.Deref(etcd.UpdatedReplicas, 0) < members {
		m.waiting = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionTrue, lodiav1alpha1.ReasonRollingOut, p.describe(f)+" until every member of etcd is ready and updated")
		return
	}
	// A release may restart etcd, a patch never does, and an edit of the class may be what mends the bucket.
	if p.revision && p.class == noClass && f.aloneWithoutBucket() {
		m.waiting = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed,
			fmt.Sprintf("%s until snapshots arrive in the bucket again, since an etcd of one member starts only while the bucket answers: mend the bucket, or give the annotation %s a new value to go on all the same",
				p.describe(f), lodiav1alpha1.MaintainRequestedAtAnnotation))
		return
	}
	// Rule 8.
	key := f.key()
	if f.free(key) {
		since := metav1.NewTime(f.now).Rfc3339Copy()
		f.take(m, c, p)
		m.slotAcquireTime, m.takesSlot = &since, true
		return
	}
	m.scheduleTime = &metav1.Time{Time: key.scheduleTime}
	m.waiting = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonFleetLimit,
		fmt.Sprintf("%s for one of the fleet's %d slots, in the order of status.target.scheduleTime", p.describe(f), f.limit))
	m.requeue = fleetRequeue
}

func (f facts) unrenderable(target string) string {
	unknown := func(field, version string) string {
		if _, ok := versions.For(version); version == "" || ok {
			return ""
		}
		return field + " " + version
	}
	if what := unknown("status.target.version", target); what != "" {
		return what
	}
	if parts := f.each(func(p part) string { return unknown(p.field, p.version) }); len(parts) > 0 {
		return parts[0]
	}
	return ""
}

// atOnce is rule 3 for the revision alone.
func (f facts) atOnce(c change) bool {
	cp := f.cp
	progressing := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionProgressing)
	addons := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAddonsApplied)
	switch {
	case targetOf(cp) == "" || revisionOf(cp) == "":
	case progressing == nil || progressing.ObservedGeneration < cp.Generation:
	// An upgrade that has not moved the version restarts nothing yet.
	case c.upgrade != nil && (!recorded(c.upgrade.Step) || !f.aloneWithoutBucket()):
	// From here on only the grant can bring the tenant back to Ready.
	case (addons == nil || addons.Status != metav1.ConditionTrue) &&
		(cp.Status.Addons == nil || cp.Status.Addons.Version == "" || addons != nil && addons.Reason == lodiav1alpha1.ReasonApplying):
	case cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) && (cp.Status.Components == nil || cp.Status.Components.ControllerManager == (lodiav1alpha1.ComponentStatus{}) || ptr.Deref(cp.Status.Components.ControllerManager.DesiredReplicas, 0) == 0):
	default:
		return false
	}
	return true
}

// aloneWithoutBucket says that a restart may stop etcd: one member alone starts only while its bucket answers (docs/decisions/etcd-druid-assumptions.md).
func (f facts) aloneWithoutBucket() bool {
	backup := meta.FindStatusCondition(f.cp.Status.Conditions, lodiav1alpha1.ConditionBackupReady)
	return ptr.Deref(f.rollouts[Etcd].Count.DesiredReplicas, 0) == 1 && backup != nil && backup.Reason == lodiav1alpha1.ReasonBackupFailed
}

// endpointMoved says whether status.endpoint is another than the one that the API server or the tenant is rendered for.
// A renderer that waits does not count: the release would come outside the window and render nothing sooner.
// The end of the wait brings the next pass.
func (f facts) endpointMoved() bool {
	endpoint, addons := f.cp.Status.Endpoint, f.cp.Status.Addons
	// Of the endpoint the Deployment holds only this address.
	advertised := f.rollouts[lodiav1alpha1.APIServerComponent].AdvertiseAddress
	return advertised != "" && endpoint.InCluster.Host != "" && advertised != endpoint.InCluster.Host && apiServerRenders(f.cp) ||
		addons != nil && addons.Endpoint != (lodiav1alpha1.EndpointStatus{}) && addons.Endpoint != endpoint && tenantRenders(f.cp)
}

// issuerStepDue says whether the second step of a change of issuer may be due.
// A release that lands between the two would hold it until the window (docs/decisions/service-account-issuer.md).
func (f facts) issuerStepDue() bool {
	return len(workloads.SteppingIssuers(f.cp.Status.ServiceAccount.Issuers)) > 0 && len(f.each(part.updating)) == 0 &&
		f.rollouts[lodiav1alpha1.APIServerComponent].Whole && apiServerRenders(f.cp)
}

// apiServerRenders says whether nothing is missing that the API server's Deployment waits for.
// It waits for an etcd that serves, and a full one does (datastore.Built.Serves).
func apiServerRenders(cp *lodiav1alpha1.ControlPlane) bool {
	datastore := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	return statuswrite.TrueAt(cp, lodiav1alpha1.ConditionCertificatesReady) &&
		datastore != nil && (datastore.Status == metav1.ConditionTrue || datastore.Reason == lodiav1alpha1.ReasonSpaceExceeded)
}

// tenantRenders says the same of Tenant. WaitingForAccess is its wait for the Secrets that it reads.
// It writes through the tenant's API server, which serves only while etcd has its quorum, so DatastoreReady counts at any generation.
func tenantRenders(cp *lodiav1alpha1.ControlPlane) bool {
	applied := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAddonsApplied)
	return statuswrite.TrueAt(cp, lodiav1alpha1.ConditionAccessReady) && (applied == nil || applied.Reason != lodiav1alpha1.ReasonWaitingForAccess) &&
		meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
}

// readyForMaintenance is what keeps Ready from True, at whatever generation each input describes.
func readyForMaintenance(cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	inputs := readiness(cp)
	addons := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAddonsApplied)
	// A held Tenant cannot end this wait, and the grant does.
	// AccessReady comes before it, so that one which is not True still names the reason.
	if addons != nil && addons.Status == metav1.ConditionFalse && strings.HasPrefix(addons.Reason, "WaitingFor") {
		inputs = slices.DeleteFunc(inputs, func(conditionType string) bool { return conditionType == lodiav1alpha1.ConditionAddonsApplied })
	}
	if c := readyOf(cp, inputs); c.Status != metav1.ConditionTrue {
		return c
	}
	return nil
}

func (f facts) key() queueKey {
	key := queueKey{scheduleTime: metav1.NewTime(f.now).Rfc3339Copy().Time, namespace: f.cp.Namespace, name: f.cp.Name}
	// A tenant that waits keeps its place.
	if s := scheduledOf(f.cp); s != nil && !s.After(f.now) {
		key.scheduleTime = s.Time
	}
	return key
}

func (f facts) free(key queueKey) bool {
	if f.unread {
		return false
	}
	taken := 0
	for _, m := range f.fleet {
		if m.slot || m.key.before(key) {
			taken++
		}
	}
	return taken < f.limit
}

// settle says how the change in cp's slot stands, and frees the slot once Ready has held for the settling time.
func (f facts) settle(m *maintenance, c change, ready *metav1.Condition, granted string) {
	cp := f.cp
	rolling := f.rolling(c, m.revision)
	if m.revision == granted && len(rolling) == 0 {
		m.settlingStartTime = settlingOf(cp)
		if m.settlingStartTime == nil {
			since := metav1.NewTime(f.now).Rfc3339Copy()
			m.settlingStartTime = &since
		}
	}
	if cause := c.cause(cp, nil); cause != "" {
		m.failed = "the change Lodia started failed: " + cause
		return
	}
	if m.settlingStartTime == nil {
		m.maintaining = "the change Lodia started rolls"
		if len(rolling) > 0 {
			m.maintaining += ": " + strings.Join(rolling, "; ")
		}
		return
	}
	since := m.settlingStartTime.Time
	if changed := readyChanged(cp, ready, f.now); changed.After(since) {
		since = changed
	}
	deadline := since.Add(f.settling)
	switch {
	case f.now.Before(deadline):
		m.maintaining = "the change Lodia started has rolled out; the ControlPlane keeps its slot of the fleet until " + deadline.UTC().Format(time.RFC3339)
		m.requeue = deadline.Sub(f.now)
	case ready.Status == metav1.ConditionTrue:
		m.slotAcquireTime, m.settlingStartTime = nil, nil
	default:
		m.failed = fmt.Sprintf("Ready is not True %s after the change Lodia started rolled out: %s: %s", duration.HumanDuration(f.settling), ready.Reason, ready.Message)
	}
}

// readyChanged is when Ready took the status that next has: now where this pass changes it, since the write stamps it.
func readyChanged(cp *lodiav1alpha1.ControlPlane, next *metav1.Condition, now time.Time) time.Time {
	if stored := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady); stored != nil && stored.Status == next.Status {
		return stored.LastTransitionTime.Time
	}
	return now
}
