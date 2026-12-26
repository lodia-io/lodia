// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/versions"
)

// facts is all that a pass decides from.
type facts struct {
	cp *lodiav1alpha1.ControlPlane
	// rollouts are the Deployments of the components, by component, and the etcd by Etcd.
	rollouts map[string]workloads.Rollout
	// backup is the pre-upgrade Backup of the upgrade on record, nil while it does not exist.
	backup *lodiav1alpha1.Backup
	// uncreated is why this pass could not create it.
	uncreated error
	// class is the present generation of the class that the Etcd runs, noClass where that is gone.
	class    lodiav1alpha1.DatastoreClassGeneration
	now      time.Time
	revision string
	// fleet is read only while a change is pending, and a change waits while unread says that it could not be.
	fleet      []member
	unread     bool
	limit      int
	settling   time.Duration
	rehearsals int
}

var noClass lodiav1alpha1.DatastoreClassGeneration

// Decision is what a pass makes of the facts.
type Decision struct {
	// CreateBackup is the name of the pre-upgrade Backup that is missing.
	CreateBackup string
	// Again is when the pass comes back, and 0 for no time.
	Again time.Duration

	// status holds every field that the decision owns.
	status    lodiav1alpha1.ControlPlaneStatus
	takesSlot bool
}

// Moves says whether d changes what the parts of the pass act by, over record.
func (d *Decision) Moves(record *lodiav1alpha1.ControlPlane) bool {
	return !equality.Semantic.DeepEqual(d.status.Target, record.Status.Target) ||
		!equality.Semantic.DeepEqual(d.status.Maintenance, record.Status.Maintenance) ||
		!equality.Semantic.DeepEqual(d.status.MemberRestore, record.Status.MemberRestore) ||
		!equality.Semantic.DeepEqual(upgradeIn(&d.status), upgradeIn(&record.Status))
}

func (d *Decision) set(next *lodiav1alpha1.ControlPlane) {
	next.Status.ObservedGeneration, next.Status.Target, next.Status.OperatorRevision = d.status.ObservedGeneration, d.status.Target, d.status.OperatorRevision
	next.Status.Kubernetes, next.Status.Maintenance, next.Status.MemberRestore = d.status.Kubernetes, d.status.Maintenance, d.status.MemberRestore
	for _, c := range d.status.Conditions {
		meta.SetStatusCondition(&next.Status.Conditions, c)
	}
}

// change is where a version change stands after a pass.
type change struct {
	target  string
	upgrade *lodiav1alpha1.UpgradeStatus
	class   lodiav1alpha1.DatastoreClassGeneration
	// unsupported is why the target stays, for the owner to fix.
	unsupported string
	// preflight is Progressing itself, for a check of a minor step that failed.
	preflight *metav1.Condition
	// waits, rehearsal and backup say how a minor step stands.
	waits                      string
	rehearsal, rehearsalFailed string
	backup, backupFailed       string
	createBackup               string
}

func decide(f facts) *Decision {
	cp := f.cp
	var progressing *metav1.Condition
	readyNow := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady)
	status := lodiav1alpha1.ControlPlaneStatus{
		ObservedGeneration: cp.Status.ObservedGeneration,
		Target:             newTarget(targetOf(cp), revisionOf(cp), classTargetOf(cp), nil),
		OperatorRevision:   cp.Status.OperatorRevision,
		Maintenance:        newMaintenance(lastHandledOf(cp), nil, nil),
		MemberRestore:      cp.Status.MemberRestore,
	}
	upgrade := upgradeOf(cp)
	d := &Decision{}
	switch {
	case !cp.DeletionTimestamp.IsZero():
		readyNow = deleting(cp)
		progressing = deletingProgressing(cp)
	case ptr.Deref(cp.Spec.Paused, false):
		progressing = pausedProgressing(cp)
		// A pause keeps the slot, as an edit does (docs/decisions/release-by-grant.md).
		status.Maintenance = newMaintenance(lastHandledOf(cp), settlingOf(cp), slotOf(cp))
	default:
		c := f.versionChange()
		readyNow = ready(cp)
		m := f.maintain(&c, readyNow)
		progressing = c.progressing(f, m)
		if observed(cp) {
			status.ObservedGeneration = new(cp.Generation)
		}
		status.Target, status.OperatorRevision = newTarget(c.target, m.revision, c.class, m.scheduleTime), f.ran(m.revision)
		status.Maintenance = newMaintenance(m.lastHandled, m.settlingStartTime, m.slotAcquireTime)
		upgrade = c.upgrade
		d.CreateBackup, d.Again, d.takesSlot = c.createBackup, m.requeue, m.takesSlot
	}
	reported := f.oldest()
	if notice := supportNotice(reported, f.now); notice != "" && cp.DeletionTimestamp.IsZero() {
		progressing.Message += "; " + notice
	}
	if reported != "" || upgrade != nil {
		status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Version: reported, Upgrade: ptr.Deref(upgrade, lodiav1alpha1.UpgradeStatus{})}
	}
	for _, condition := range []*metav1.Condition{progressing, readyNow} {
		if condition != nil {
			status.Conditions = append(status.Conditions, *condition)
		}
	}
	d.status = status
	return d
}

func pausedProgressing(cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	return newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused, "spec.paused is true: only KubeconfigRequests and ComponentCredentials are served")
}

func deletingProgressing(cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	if ptr.Deref(cp.Spec.Paused, false) {
		return pausedProgressing(cp)
	}
	return newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, "the ControlPlane is being deleted: no change rolls")
}

func deleting(cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	message := "the ControlPlane is being deleted"
	datastore := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	switch {
	case !slices.Contains(cp.Finalizers, lodiav1alpha1.DatastoreFinalizer):
		message += ": the finalizer " + lodiav1alpha1.DatastoreFinalizer + " is gone"
		if len(cp.Finalizers) > 0 {
			message += ", and the ControlPlane stays until these finalizers are removed: " + strings.Join(slices.Sorted(slices.Values(cp.Finalizers)), ", ")
		}
	case ptr.Deref(cp.Spec.Paused, false):
		message += ": the deletion waits until spec.paused is false"
	// Any other reason is from before the deletion.
	case datastore != nil && datastore.Reason == lodiav1alpha1.ReasonDeleting:
		message = named(datastore)
	}
	return newCondition(cp, lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, message)
}

// endOfSupportNotice is in days.
const endOfSupportNotice = 60

func supportNotice(version string, now time.Time) string {
	minor, _ := versions.Minor(version)
	day, ok := versions.EndOfSupport(minor)
	switch {
	case !ok || now.Before(day.AddDate(0, 0, -endOfSupportNotice)):
		return ""
	case now.Before(day):
		return fmt.Sprintf("Kubernetes %s reaches its end of support on %s", minor, day.Format(time.DateOnly))
	}
	return fmt.Sprintf("Kubernetes %s reached its end of support on %s", minor, day.Format(time.DateOnly))
}

func newTarget(version, revision string, class lodiav1alpha1.DatastoreClassGeneration, scheduleTime *metav1.Time) *lodiav1alpha1.Target {
	if version == "" && revision == "" && class == noClass && scheduleTime == nil {
		return nil
	}
	return &lodiav1alpha1.Target{Version: version, OperatorRevision: revision, DatastoreClass: class, ScheduleTime: scheduleTime}
}

func newMaintenance(lastHandled string, settlingStartTime, slotAcquireTime *metav1.Time) *lodiav1alpha1.MaintenanceStatus {
	if lastHandled == "" && settlingStartTime == nil && slotAcquireTime == nil {
		return nil
	}
	return &lodiav1alpha1.MaintenanceStatus{LastHandled: lastHandled, SettlingStartTime: settlingStartTime, SlotAcquireTime: slotAcquireTime}
}

func targetOf(cp *lodiav1alpha1.ControlPlane) string {
	if cp.Status.Target != nil {
		return cp.Status.Target.Version
	}
	return ""
}

func revisionOf(cp *lodiav1alpha1.ControlPlane) string {
	if cp.Status.Target != nil {
		return cp.Status.Target.OperatorRevision
	}
	return ""
}

func classTargetOf(cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.DatastoreClassGeneration {
	if cp.Status.Target != nil {
		return cp.Status.Target.DatastoreClass
	}
	return noClass
}

func runningClass(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.DatastoreClassStatus {
	if c := &cp.Status.Datastore.ClassRef; *c != (lodiav1alpha1.DatastoreClassStatus{}) {
		return c
	}
	return nil
}

func scheduledOf(cp *lodiav1alpha1.ControlPlane) *metav1.Time {
	if cp.Status.Target != nil {
		return cp.Status.Target.ScheduleTime
	}
	return nil
}

func lastHandledOf(cp *lodiav1alpha1.ControlPlane) string {
	if cp.Status.Maintenance != nil {
		return cp.Status.Maintenance.LastHandled
	}
	return ""
}

func settlingOf(cp *lodiav1alpha1.ControlPlane) *metav1.Time {
	if cp.Status.Maintenance != nil {
		return cp.Status.Maintenance.SettlingStartTime
	}
	return nil
}

func slotOf(cp *lodiav1alpha1.ControlPlane) *metav1.Time {
	if cp.Status.Maintenance != nil {
		return cp.Status.Maintenance.SlotAcquireTime
	}
	return nil
}

func upgradeOf(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.UpgradeStatus {
	return upgradeIn(&cp.Status)
}

func upgradeIn(status *lodiav1alpha1.ControlPlaneStatus) *lodiav1alpha1.UpgradeStatus {
	if k := status.Kubernetes; k != nil && k.Upgrade != (lodiav1alpha1.UpgradeStatus{}) {
		return &k.Upgrade
	}
	return nil
}

// versionChange moves the target towards spec.version (docs/decisions/upgrade-order.md).
func (f facts) versionChange() change {
	cp := f.cp
	want := cp.Spec.Version
	c := change{target: targetOf(cp), upgrade: upgradeOf(cp), class: f.classTarget()}
	ahead, _ := versions.MinorsAhead(c.target, want)
	// An edit back to the target's minor gives up the step, also where that minor is one Lodia no longer runs.
	if ahead == 0 && c.upgrade != nil && recorded(c.upgrade.Step) {
		c.upgrade = nil
	}
	if _, ok := versions.For(want); !ok {
		c.unsupported = fmt.Sprintf("spec.version %s is not of a minor Lodia runs: %s", want, strings.Join(versions.Minors(), ", "))
		c.settle(f)
		return c
	}
	if c.target == "" {
		c.target = want
		return c
	}
	switch {
	case ahead > 0:
		f.minorStep(&c)
	// The schema keeps spec.version from an older minor than the target's, and no minor is ever rolled back.
	// With patch updates the target only moves up: one may have taken it past spec.version.
	case ahead == 0 && want != c.target && (!patchUpdates(cp) || versions.Newer(want, c.target)):
		c.upgrade = moved(c.upgrade, f.now)
		c.target = want
		c.settle(f)
	default:
		c.settle(f)
	}
	return c
}

// classTarget is what the Etcd runs where no target is stored, and where no grant can bring it to the stored one.
// There the class is at what the Etcd runs already, as after somebody has made the Etcd again by hand, or it is gone.
func (f facts) classTarget() lodiav1alpha1.DatastoreClassGeneration {
	stored, running := classTargetOf(f.cp), runningClass(f.cp)
	if running != nil && (stored == noClass || f.class == running.DatastoreClassGeneration || f.class == noClass) {
		return running.DatastoreClassGeneration
	}
	return stored
}

func classGeneration(running *lodiav1alpha1.DatastoreClassStatus, g lodiav1alpha1.DatastoreClassGeneration) string {
	// The class was made again under its name.
	if g.UID != running.UID {
		return fmt.Sprintf("%d of UID %s", g.Generation, g.UID)
	}
	return strconv.FormatInt(g.Generation, 10)
}

func patchUpdates(cp *lodiav1alpha1.ControlPlane) bool {
	m := cp.Spec.Maintenance
	return m != nil && m.AutoUpdate != nil && ptr.Deref(m.AutoUpdate.KubernetesVersion, false)
}

func (f facts) patchUpdate(c change) string {
	spec := f.cp.Spec.Version
	minor, _ := versions.Minor(c.target)
	specMinor, _ := versions.Minor(spec)
	latest, ok := versions.Latest(minor)
	if !patchUpdates(f.cp) || !ok || specMinor != minor {
		return ""
	}
	newest := spec
	if versions.Newer(latest, spec) {
		newest = latest
	}
	if !versions.Newer(newest, c.target) {
		return ""
	}
	return newest
}

func (f facts) patch(c *change, version string) {
	// A first target is no upgrade.
	if targetOf(f.cp) != "" {
		c.upgrade = moved(c.upgrade, f.now)
	}
	c.target = version
}

// moved is the upgrade once the target has moved.
func moved(upgrade *lodiav1alpha1.UpgradeStatus, now time.Time) *lodiav1alpha1.UpgradeStatus {
	started := metav1.NewTime(now).Rfc3339Copy()
	if upgrade != nil {
		started = upgrade.StartTime
	}
	return &lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepAPIServer, StartTime: started}
}

// settle tells the step from what runs, but for one that is recorded.
func (c *change) settle(f facts) {
	if c.upgrade == nil || recorded(c.upgrade.Step) {
		return
	}
	for _, p := range f.parts() {
		if p.notAt(c.target) != "" {
			c.upgrade = &lodiav1alpha1.UpgradeStatus{Step: p.step, StartTime: c.upgrade.StartTime}
			return
		}
	}
	c.upgrade = nil
}

// recorded is for the steps that only status can tell: during them the same runs as after a finished upgrade.
func recorded(step lodiav1alpha1.UpgradeStep) bool {
	return step == lodiav1alpha1.UpgradeStepRehearsal || step == lodiav1alpha1.UpgradeStepBackup
}

func (f facts) minorStep(c *change) {
	cp := f.cp
	next, nextMinor, inTable := versions.Step(cp.Spec.Version, c.target)
	switch {
	case c.upgrade != nil && recorded(c.upgrade.Step):
		if !inTable {
			c.unsupported = notInTable(nextMinor)
			return
		}
		if c.upgrade.Step == lodiav1alpha1.UpgradeStepRehearsal || !passedAt(cp, next) {
			c.upgrade = &lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepRehearsal, StartTime: c.upgrade.StartTime}
			f.rehearse(c, next)
			return
		}
		f.takeBackup(c, next)
		return
	case c.upgrade != nil:
		c.settle(f)
		if c.upgrade != nil {
			return
		}
	}
	if !f.allAt(c.target) {
		c.waits = fmt.Sprintf("the minor step towards %s waits until every part runs %s", cp.Spec.Version, c.target)
		return
	}
	switch {
	case !inTable:
		c.unsupported = notInTable(nextMinor)
		return
	case !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionDatastoreReady):
		c.preflight = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore,
			fmt.Sprintf("the minor step to %s waits for DatastoreReady", next))
		return
	case cp.Status.Nodes == (lodiav1alpha1.NodesStatus{}):
		c.preflight = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForNodes,
			fmt.Sprintf("the minor step to %s waits: the nodes are not listed yet", next))
		return
	case ptr.Deref(cp.Status.Nodes.Truncated, false):
		c.preflight = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForNodes,
			fmt.Sprintf("the minor step to %s waits: the nodes could not all be counted", next))
		return
	}
	if kubelet := cp.Status.Nodes.OldestKubeletVersion; kubelet != "" {
		if behind, ok := versions.MinorsAhead(kubelet, nextMinor); ok && behind > maxKubeletSkew {
			c.preflight = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForNodes,
				fmt.Sprintf("the oldest kubelet, %s, is more than %d minors older than %s: upgrade the nodes first", kubelet, maxKubeletSkew, nextMinor))
			return
		}
	}
	if meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionControllerManagerHeld) {
		c.preflight = newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerHeld,
			fmt.Sprintf("the minor step to %s waits until the controller manager is no longer held", next))
		return
	}
	c.upgrade = &lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepRehearsal, StartTime: metav1.NewTime(f.now).Rfc3339Copy()}
	f.rehearse(c, next)
}

const noRehearsal = "no rehearsal ran: fleet.maxConcurrentRehearsals is 0"

func (f facts) rehearse(c *change, next string) {
	cp := f.cp
	if f.rehearsals == 0 || passedAt(cp, next) {
		c.upgrade = &lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepBackup, StartTime: c.upgrade.StartTime}
		f.takeBackup(c, next)
		return
	}
	rehearsed := rehearsedAbout(cp, next)
	switch {
	case rehearsed != nil && rehearsed.ObservedGeneration == cp.Generation && rehearsed.Status == metav1.ConditionFalse:
		c.rehearsalFailed = fmt.Sprintf("%s: %s: %s", lodiav1alpha1.ConditionRehearsed, rehearsed.Reason, rehearsed.Message)
	default:
		c.rehearsal = "rehearsing the step to " + next + " on a copy"
		if rehearsed != nil && rehearsed.Message != "" {
			c.rehearsal += ": " + rehearsed.Message
		}
	}
}

func rehearsedAbout(cp *lodiav1alpha1.ControlPlane, next string) *metav1.Condition {
	if cp.Status.Rehearsal == (lodiav1alpha1.RehearsalStatus{}) || cp.Status.Rehearsal.Version != next {
		return nil
	}
	return meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionRehearsed)
}

// passedAt goes by the object's generation: a spec that was edited after the rehearsal is rehearsed again, even at the Backup.
func passedAt(cp *lodiav1alpha1.ControlPlane, next string) bool {
	rehearsed := rehearsedAbout(cp, next)
	return rehearsed != nil && rehearsed.ObservedGeneration == cp.Generation && rehearsed.Status == metav1.ConditionTrue && rehearsed.Reason == lodiav1alpha1.ReasonPassed
}

// maxKubeletSkew is what the version skew policy allows (https://kubernetes.io/releases/version-skew-policy/#kubelet).
const maxKubeletSkew = 3

func notInTable(minor string) string {
	return fmt.Sprintf("the next minor, %s, is not one Lodia runs: %s", minor, strings.Join(versions.Minors(), ", "))
}

func (f facts) takeBackup(c *change, next string) {
	name, taken := backupName(f.cp, c.target, c.upgrade), f.backupOf(*c)
	if taken == nil {
		c.createBackup = name
		c.backup = fmt.Sprintf("the Backup %s is being created before the target moves to %s", name, next)
		if f.uncreated != nil {
			c.backup = fmt.Sprintf("the Backup %s, after which the target moves to %s, could not be created: %s", name, next, apistatus.Why(f.uncreated))
		}
		return
	}
	if !taken.DeletionTimestamp.IsZero() {
		c.backup = fmt.Sprintf("the Backup %s is being deleted, and another is taken once it is gone", name)
		return
	}
	ready := backupReady(taken)
	switch {
	case completed(ready), noBackupStore(ready):
		if c.failure(f.cp) == "" {
			c.target, c.upgrade = next, moved(c.upgrade, f.now)
		}
	case ready == nil:
		c.backup = fmt.Sprintf("the Backup %s has reported nothing yet", name)
	case ready.Status == metav1.ConditionFalse && slices.Contains(backupFailures, ready.Reason):
		c.backupFailed = fmt.Sprintf("Backup %s is %s: %s; delete it, and Lodia takes another", name, ready.Reason, restore.Why(ready))
	default:
		c.backup = fmt.Sprintf("the Backup %s: %s: %s", name, ready.Reason, ready.Message)
	}
}

var backupFailures = []string{lodiav1alpha1.ReasonFailed, lodiav1alpha1.ReasonSealLost}

func completed(ready *metav1.Condition) bool {
	return ready != nil && ready.Status == metav1.ConditionTrue && ready.Reason == lodiav1alpha1.ReasonCompleted
}

func noBackupStore(ready *metav1.Condition) bool {
	return ready != nil && ready.Status == metav1.ConditionFalse && ready.Reason == lodiav1alpha1.ReasonNoBackupStore
}

// backupName names the pre-upgrade Backup of upgrade: while its step is recorded, target is still at the minor before.
func backupName(cp *lodiav1alpha1.ControlPlane, target string, upgrade *lodiav1alpha1.UpgradeStatus) string {
	if upgrade == nil {
		return ""
	}
	minor, _ := versions.Minor(target)
	if recorded(upgrade.Step) {
		minor, _ = versions.Next(minor)
	}
	return lodiav1alpha1.PreUpgradeBackupName(cp.Name, minor, cp.UID, upgrade.StartTime)
}

// backupOf is the Backup of c's upgrade, and nil for one that this pass begins: f.backup is then of the upgrade before.
func (f facts) backupOf(c change) *lodiav1alpha1.Backup {
	if f.backup == nil || f.backup.Name != backupName(f.cp, c.target, c.upgrade) {
		return nil
	}
	return f.backup
}

// oldest is the oldest version that a part reports, and empty until every one of them reports its own.
func (f facts) oldest() string {
	var reported []string
	for _, p := range f.parts() {
		if p.step != "" {
			reported = append(reported, p.version)
		}
	}
	oldest, _ := versions.Oldest(reported...)
	return oldest
}

var refusals = contract.Refusals()

// upgradeFailures are the reasons that stop a change (docs/decisions/upgrade-order.md).
var upgradeFailures = append(slices.Clone(refusals), lodiav1alpha1.ReasonProgressDeadlineExceeded)

// retried leaves out a refusal that only the grant can try, until that has come
// (docs/decisions/held-writes-by-dry-run.md).
func (f facts) retried(granted string) func(*metav1.Condition) bool {
	return func(condition *metav1.Condition) bool {
		return granted == f.revision || condition.Reason != lodiav1alpha1.ReasonRefusedBeforeHold
	}
}

// failure is why an upgrade under way has stopped.
func (c change) failure(cp *lodiav1alpha1.ControlPlane) string {
	if c.upgrade == nil {
		return ""
	}
	return c.cause(cp, nil)
}

// failed is why a change has stopped, by the conditions that counts takes, or by all where it is nil.
// With no change on its way only a refusal counts, since that needs a person: a rollout that stands still is of the owner's edit.
func (c change) failed(f facts, granted string, counts func(*metav1.Condition) bool) string {
	if c.upgrade == nil && f.ran(granted) == granted && len(f.each(func(p part) string { return p.notOn(c.class) })) == 0 {
		return quoted(stopping(f.cp, refusals, counts))
	}
	return c.cause(f.cp, counts)
}

func (c change) cause(cp *lodiav1alpha1.ControlPlane, counts func(*metav1.Condition) bool) string {
	if c.rehearsalFailed != "" {
		return c.rehearsalFailed
	}
	if c.backupFailed != "" {
		return c.backupFailed
	}
	return quoted(stopping(cp, upgradeFailures, counts))
}

func quoted(condition *metav1.Condition) string {
	if condition == nil {
		return ""
	}
	return fmt.Sprintf("%s: %s: %s", condition.Type, condition.Reason, condition.Message)
}

// stopping is the first input of Ready with one of reasons, RefusedBeforeHold after any other, since it keeps no release from its grant.
func stopping(cp *lodiav1alpha1.ControlPlane, reasons []string, counts func(*metav1.Condition) bool) *metav1.Condition {
	var untried *metav1.Condition
	for _, conditionType := range readiness(cp) {
		switch condition := meta.FindStatusCondition(cp.Status.Conditions, conditionType); {
		case condition == nil || !slices.Contains(reasons, condition.Reason) || counts != nil && !counts(condition):
		case condition.Reason != lodiav1alpha1.ReasonRefusedBeforeHold:
			return condition
		case untried == nil:
			untried = condition
		}
	}
	return untried
}

func (c change) progressing(f facts, m maintenance) *metav1.Condition {
	condition := c.reason(f, m)
	if m.note != "" {
		condition.Message += "; " + m.note
	}
	if m.zone != "" && condition.Reason != lodiav1alpha1.ReasonTimeZoneUnsupported {
		condition.Message += "; " + m.zone
	}
	if m.waiting != nil && condition != m.waiting {
		condition.Message += "; " + m.waiting.Message
	}
	return condition
}

func (c change) reason(f facts, m maintenance) *metav1.Condition {
	cp := f.cp
	progressing := func(status metav1.ConditionStatus, reason, message string) *metav1.Condition {
		return newCondition(cp, lodiav1alpha1.ConditionProgressing, status, reason, message)
	}
	switch {
	case c.unsupported != "":
		return progressing(metav1.ConditionFalse, lodiav1alpha1.ReasonUnsupported, c.unsupported)
	case m.unsupported != "":
		return progressing(metav1.ConditionFalse, lodiav1alpha1.ReasonUnsupported, m.unsupported)
	}
	if why := c.failed(f, m.revision, nil); why != "" && m.slotAcquireTime == nil {
		return progressing(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, why)
	}
	switch {
	case m.failed != "":
		return progressing(metav1.ConditionFalse, lodiav1alpha1.ReasonMaintenanceFailed, m.failed)
	case m.zone != "":
		return progressing(metav1.ConditionFalse, lodiav1alpha1.ReasonTimeZoneUnsupported, m.zone)
	case m.maintaining != "":
		return progressing(metav1.ConditionTrue, lodiav1alpha1.ReasonMaintaining, m.maintaining)
	case c.preflight != nil:
		return c.preflight
	}
	if lag := lagging(cp); len(lag) > 0 {
		return progressing(metav1.ConditionTrue, lodiav1alpha1.ReasonLatestGenerationNotObserved, fmt.Sprintf("generation %d is not taken up yet: %s", cp.Generation, strings.Join(lag, ", ")))
	}
	rolling := f.rolling(c, m.revision)
	switch {
	case c.upgrade != nil:
		return progressing(metav1.ConditionTrue, lodiav1alpha1.ReasonUpgrading, c.upgradingMessage(f, rolling))
	case len(rolling) > 0:
		message := strings.Join(rolling, "; ")
		if c.waits != "" {
			message = c.waits + ": " + message
		}
		return progressing(metav1.ConditionTrue, lodiav1alpha1.ReasonRollingOut, message)
	case m.waiting != nil:
		return m.waiting
	}
	return progressing(metav1.ConditionFalse, lodiav1alpha1.ReasonIdle, "no upgrade is running")
}

func (c change) upgradingMessage(f facts, rolling []string) string {
	if c.upgrade.Step == lodiav1alpha1.UpgradeStepRehearsal {
		return c.rehearsal
	}
	if c.upgrade.Step == lodiav1alpha1.UpgradeStepBackup {
		if next, _, _ := versions.Step(f.cp.Spec.Version, c.target); f.rehearsals == 0 && !passedAt(f.cp, next) {
			return c.backup + "; " + noRehearsal
		}
		return c.backup
	}
	message := fmt.Sprintf("upgrading to %s, step %s", c.target, c.upgrade.Step)
	if len(rolling) > 0 {
		message += ": " + strings.Join(rolling, "; ")
	}
	taken := f.backupOf(c)
	if taken == nil {
		return message
	}
	if ready := backupReady(taken); noBackupStore(ready) {
		message += "; no pre-upgrade Backup was taken: " + ready.Message
	}
	if f.rehearsals == 0 && !passedAt(f.cp, c.target) {
		message += "; " + noRehearsal
	}
	return message
}

func backupReady(backup *lodiav1alpha1.Backup) *metav1.Condition {
	return meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
}
