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
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statusapply"
	"go.lodia.io/lodia/internal/versions"
)

// facts is all that a pass decides from.
type facts struct {
	cp *lodiav1alpha1.ControlPlane
	// backup is the one of the minor that backupMinor names, nil while it does
	// not exist.
	backup *lodiav1alpha1.Backup
	// class is the present generation of the class that the Etcd runs, noClass
	// where that is gone.
	class    lodiav1alpha1.DatastoreClassGeneration
	now      time.Time
	revision string
	// fleet is read only while a change is pending.
	fleet      []member
	limit      int
	settling   time.Duration
	rehearsals int
}

var noClass lodiav1alpha1.DatastoreClassGeneration

type decision struct {
	// status holds every field that Lifecycle owns, since an apply that leaves
	// one out removes it.
	status       lodiav1alpha1.ControlPlaneStatus
	createBackup string
	requeue      time.Duration
	takesSlot    bool
	movesMinor   bool
}

func (d decision) fieldsDiffer(cp *lodiav1alpha1.ControlPlane) bool {
	return !ptr.Equal(d.status.ObservedGeneration, cp.Status.ObservedGeneration) ||
		!equality.Semantic.DeepEqual(d.status.Target, cp.Status.Target) ||
		!equality.Semantic.DeepEqual(d.status.Kubernetes, cp.Status.Kubernetes) ||
		!equality.Semantic.DeepEqual(d.status.Maintenance, cp.Status.Maintenance)
}

func (d decision) differs(cp *lodiav1alpha1.ControlPlane) bool {
	return d.fieldsDiffer(cp) || slices.ContainsFunc(d.status.Conditions, func(c metav1.Condition) bool {
		return statusapply.Differs(meta.FindStatusCondition(cp.Status.Conditions, c.Type), c)
	})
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
	movesMinor                 bool
}

func decide(f facts) decision {
	cp := f.cp
	var progressing *metav1.Condition
	readyNow := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady)
	status := lodiav1alpha1.ControlPlaneStatus{
		ObservedGeneration: cp.Status.ObservedGeneration,
		Target:             newTarget(targetOf(cp), revisionOf(cp), classTargetOf(cp), nil),
		Maintenance:        newMaintenance(lastHandledOf(cp), nil, nil),
	}
	upgrade := upgradeOf(cp)
	var d decision
	switch {
	case !cp.DeletionTimestamp.IsZero():
		readyNow = deleting(cp)
		progressing = deletingProgressing(cp)
	case ptr.Deref(cp.Spec.Paused, false):
		progressing = pausedProgressing(cp)
		// A pause keeps the slot, as an edit does
		// (docs/decisions/release-by-grant.md).
		status.Maintenance = newMaintenance(lastHandledOf(cp), settlingOf(cp), slotOf(cp))
	default:
		c := f.versionChange()
		readyNow = ready(cp)
		m := f.maintain(&c, readyNow)
		progressing = c.progressing(f, m)
		if observed(cp) {
			status.ObservedGeneration = new(cp.Generation)
		}
		status.Target = newTarget(c.target, m.revision, c.class, m.scheduleTime)
		status.Maintenance = newMaintenance(m.lastHandled, m.settlingStartTime, m.slotAcquireTime)
		upgrade = c.upgrade
		d.createBackup, d.requeue, d.takesSlot, d.movesMinor = c.createBackup, m.requeue, m.takesSlot, c.movesMinor
	}
	reported := oldestReported(cp)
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
	return newCondition(cp, lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused, "spec.paused is true: Lodia reconciles nothing")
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
	if k := cp.Status.Kubernetes; k != nil && k.Upgrade != (lodiav1alpha1.UpgradeStatus{}) {
		return &k.Upgrade
	}
	return nil
}

// versionChange moves the target towards spec.version
// (docs/decisions/upgrade-order.md).
func (f facts) versionChange() change {
	cp := f.cp
	want := cp.Spec.Version
	c := change{target: targetOf(cp), upgrade: upgradeOf(cp), class: f.classTarget()}
	if _, ok := versions.For(want); !ok {
		c.unsupported = fmt.Sprintf("spec.version %s is not of a minor Lodia runs: %s", want, strings.Join(versions.Minors(), ", "))
		c.settle(cp)
		return c
	}
	if c.target == "" {
		c.target = want
		return c
	}
	ahead, ok := versions.MinorsAhead(c.target, want)
	switch {
	// CEL keeps spec's minor from decreasing, so this is a hand-edited status,
	// and a minor is never rolled back.
	case !ok || ahead < 0:
		c.unsupported = fmt.Sprintf("spec.version %s is an older minor than the target %s, which stays", want, c.target)
		c.settle(cp)
	case ahead > 0:
		f.minorStep(&c)
	// With patch updates the target only moves up: one may have taken it past
	// spec.version.
	case want != c.target && (!patchUpdates(cp) || versions.Newer(want, c.target)):
		c.upgrade = moved(c.upgrade, f.now)
		c.target = want
	default:
		c.settle(cp)
	}
	return c
}

// classTarget is what the Etcd runs where no target is stored, and where no grant
// can bring it to the stored one. There the class is at what the Etcd runs
// already, as after somebody has made the Etcd again by hand, or it is gone.
func (f facts) classTarget() lodiav1alpha1.DatastoreClassGeneration {
	stored, running := classTargetOf(f.cp), runningClass(f.cp)
	if running != nil && (stored == noClass || f.class == running.DatastoreClassGeneration || f.class == noClass) {
		return running.DatastoreClassGeneration
	}
	return stored
}

func classBehind(cp *lodiav1alpha1.ControlPlane, target lodiav1alpha1.DatastoreClassGeneration) []string {
	running := runningClass(cp)
	if running == nil || running.DatastoreClassGeneration == target {
		return nil
	}
	return []string{fmt.Sprintf("etcd: runs DatastoreClass %s generation %d, not %s", running.Name, running.Generation, classGeneration(running, target))}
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
func (c *change) settle(cp *lodiav1alpha1.ControlPlane) {
	if c.upgrade == nil || recorded(c.upgrade.Step) {
		return
	}
	for _, part := range parts(cp) {
		if part.version != c.target {
			c.upgrade = &lodiav1alpha1.UpgradeStatus{Step: part.step, StartTime: c.upgrade.StartTime}
			return
		}
	}
	c.upgrade = nil
}

// recorded is for the steps that only status can tell: during them the same
// runs as after a finished upgrade.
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
			f.rehearse(c, next, nextMinor)
			return
		}
		f.takeBackup(c, next, nextMinor)
		return
	case c.upgrade != nil:
		c.settle(cp)
		if c.upgrade != nil {
			return
		}
	}
	if !allAtTarget(cp, c.target) {
		c.waits = fmt.Sprintf("the minor step towards %s waits until every part runs %s", cp.Spec.Version, c.target)
		return
	}
	switch {
	case !inTable:
		c.unsupported = notInTable(nextMinor)
		return
	case !statusapply.TrueAt(cp, lodiav1alpha1.ConditionDatastoreReady):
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
	f.rehearse(c, next, nextMinor)
}

const noRehearsal = "no rehearsal ran: fleet.maxConcurrentRehearsals is 0"

func (f facts) rehearse(c *change, next, minor string) {
	cp := f.cp
	if f.rehearsals == 0 || passedAt(cp, next) {
		c.upgrade = &lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepBackup, StartTime: c.upgrade.StartTime}
		f.takeBackup(c, next, minor)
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

// passedAt goes by the object's generation: a spec that was edited after the
// rehearsal is rehearsed again, even at the Backup.
func passedAt(cp *lodiav1alpha1.ControlPlane, next string) bool {
	rehearsed := rehearsedAbout(cp, next)
	return rehearsed != nil && rehearsed.ObservedGeneration == cp.Generation && rehearsed.Status == metav1.ConditionTrue && rehearsed.Reason == lodiav1alpha1.ReasonPassed
}

// maxKubeletSkew is what the version skew policy allows
// (https://kubernetes.io/releases/version-skew-policy/#kubelet).
const maxKubeletSkew = 3

// clockSkew is how far the operator's clock, which gives upgrade.startTime, may
// be from the API server's, which gives a Backup's creationTimestamp.
const clockSkew = time.Minute

func notInTable(minor string) string {
	return fmt.Sprintf("the next minor, %s, is not one Lodia runs: %s", minor, strings.Join(versions.Minors(), ", "))
}

func (f facts) takeBackup(c *change, next, minor string) {
	name := lodiav1alpha1.PreUpgradeBackupName(f.cp.Name, minor, f.cp.UID)
	if f.backup == nil {
		c.createBackup = name
		c.backup = fmt.Sprintf("the Backup %s is being created before the target moves to %s", name, next)
		return
	}
	if !f.backup.DeletionTimestamp.IsZero() {
		c.backup = fmt.Sprintf("the Backup %s is being deleted, and another is taken once it is gone", name)
		return
	}
	ready := meta.FindStatusCondition(f.backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	switch {
	case completed(ready), noBackupStore(ready):
		if c.failure(f.cp) == "" {
			c.target, c.upgrade, c.movesMinor = next, moved(c.upgrade, f.now), true
		}
	case ready == nil:
		c.backup = fmt.Sprintf("the Backup %s has reported nothing yet", name)
	case ready.Status == metav1.ConditionFalse && slices.Contains(backupFailures, ready.Reason):
		c.backupFailed = fmt.Sprintf("the Backup %s: %s: %s; delete it and Lodia takes another", name, ready.Reason, ready.Message)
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

// backupMinor names the minor whose Backup the pass reads: that of the upgrade
// under way, or of the next step, also where this pass starts it.
func backupMinor(cp *lodiav1alpha1.ControlPlane) string {
	target, upgrade := targetOf(cp), upgradeOf(cp)
	if target == "" {
		return ""
	}
	targetMinor, _ := versions.Minor(target)
	ahead, ok := versions.MinorsAhead(target, cp.Spec.Version)
	later := ok && ahead > 0
	if upgrade != nil && !recorded(upgrade.Step) && (!later || !allAtTarget(cp, target)) {
		return targetMinor
	}
	if !later {
		return ""
	}
	next, _ := versions.Next(targetMinor)
	return next
}

type part struct {
	name, version string
	step          lodiav1alpha1.UpgradeStep
}

// parts are in the order in which an upgrade reaches them.
func parts(cp *lodiav1alpha1.ControlPlane) []part {
	var apiServer, controllerManager, scheduler *lodiav1alpha1.ComponentStatus
	if c := cp.Status.Components; c != nil {
		apiServer, controllerManager, scheduler = &c.APIServer.ComponentStatus, &c.ControllerManager, &c.Scheduler
	}
	version := func(c *lodiav1alpha1.ComponentStatus) string {
		if c != nil {
			return c.Version
		}
		return ""
	}
	addons := ""
	if a := cp.Status.Addons; a != nil {
		addons = a.Version
	}
	return []part{
		{"kube-apiserver", version(apiServer), lodiav1alpha1.UpgradeStepAPIServer},
		{"kube-controller-manager", version(controllerManager), lodiav1alpha1.UpgradeStepControllerManager},
		{"kube-scheduler", version(scheduler), lodiav1alpha1.UpgradeStepScheduler},
		{"the addons", addons, lodiav1alpha1.UpgradeStepAddons},
	}
}

func allAtTarget(cp *lodiav1alpha1.ControlPlane, target string) bool {
	return !slices.ContainsFunc(parts(cp), func(p part) bool { return p.version != target })
}

func notAtTarget(cp *lodiav1alpha1.ControlPlane, target string) []string {
	var behind []string
	for _, p := range parts(cp) {
		switch {
		case p.version == "":
			behind = append(behind, p.name+": reports no version")
		case p.version != target:
			behind = append(behind, fmt.Sprintf("%s: reports %s, not %s", p.name, p.version, target))
		}
	}
	return behind
}

var refusals = contract.Refusals()

// upgradeFailures are the reasons that stop a change
// (docs/decisions/upgrade-order.md).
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

// failed is why a change has stopped, by the conditions that counts takes, or
// by all where it is nil. With no change on its way only a refusal counts,
// since that needs a person.
func (c change) failed(f facts, granted string, counts func(*metav1.Condition) bool) string {
	if c.upgrade == nil && len(behind(f.cp, granted, f.revision)) == 0 && len(classBehind(f.cp, c.class)) == 0 {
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

// stopping is the first input of Ready with one of reasons, RefusedBeforeHold
// after any other, since it keeps no release from its grant.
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

func (c change) rolling(f facts, granted string) []string {
	return slices.Concat(rollingOut(f.cp), issuerStep(f.cp), notAtTarget(f.cp, c.target), behind(f.cp, granted, f.revision), classBehind(f.cp, c.class))
}

func (c change) progressing(f facts, m maintenance) *metav1.Condition {
	condition := c.reason(f, m)
	if m.note != "" {
		condition.Message += "; " + m.note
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
	rolling := c.rolling(f, m.revision)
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
	if ready := backupReady(f.backup); noBackupStore(ready) && !f.backup.CreationTimestamp.Time.Before(c.upgrade.StartTime.Add(-clockSkew)) {
		message += "; no pre-upgrade Backup was taken: " + ready.Message
	}
	if f.rehearsals == 0 && f.backup != nil && !f.backup.CreationTimestamp.Time.Before(c.upgrade.StartTime.Add(-clockSkew)) && !passedAt(f.cp, c.target) {
		message += "; " + noRehearsal
	}
	return message
}

func backupReady(backup *lodiav1alpha1.Backup) *metav1.Condition {
	if backup == nil {
		return nil
	}
	return meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
}
