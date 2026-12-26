// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/workloads"
)

// Etcd is the key of the etcd among the rollouts that Decide takes, which are otherwise by component.
const Etcd = "etcd"

// part is one of those that a version change and a release reach.
type part struct {
	name string
	// step is its step of an upgrade, and none for etcd, which has no version of Kubernetes.
	step lodiav1alpha1.UpgradeStep
	// version is the last that the part ran whole, and field where the status has it.
	field, version string
	// made says that the part is there, and revision is the operator revision that it carries.
	made     bool
	revision string
	// count is nil for the addons, and for a component that never had a Deployment.
	count *lodiav1alpha1.RolloutCount
	unit  string
	// class is etcd's.
	class *lodiav1alpha1.DatastoreClassStatus
}

// parts are in the order in which an upgrade reaches them, with etcd at the end.
func (f facts) parts() []part {
	components, addons := ptr.Deref(f.cp.Status.Components, lodiav1alpha1.ComponentsStatus{}), ptr.Deref(f.cp.Status.Addons, lodiav1alpha1.AddonsStatus{})
	component := func(name, field string, step lodiav1alpha1.UpgradeStep, status lodiav1alpha1.ComponentStatus) part {
		p := part{name: name, step: step, field: "status.components." + field + ".version", version: status.Version, unit: "replicas"}
		rollout, made := f.rollouts[name]
		if p.made = made; made || status != (lodiav1alpha1.ComponentStatus{}) {
			p.revision, p.count = rollout.Revision, &rollout.Count
		}
		return p
	}
	etcd := part{name: Etcd, unit: "members", class: runningClass(f.cp)}
	if rollout, made := f.rollouts[Etcd]; made {
		etcd.made, etcd.revision, etcd.count = true, rollout.Revision, &rollout.Count
	}
	return []part{
		component(lodiav1alpha1.APIServerComponent, "apiServer", lodiav1alpha1.UpgradeStepAPIServer, components.APIServer.ComponentStatus),
		component(lodiav1alpha1.ControllerManagerComponent, "controllerManager", lodiav1alpha1.UpgradeStepControllerManager, components.ControllerManager),
		component(lodiav1alpha1.SchedulerComponent, "scheduler", lodiav1alpha1.UpgradeStepScheduler, components.Scheduler),
		{name: "the addons", step: lodiav1alpha1.UpgradeStepAddons, field: "status.addons.version", version: addons.Version, made: addons.Version != "", revision: addons.OperatorRevision},
		etcd,
	}
}

// updating says how far its rollout is, and is empty for one that is whole.
func (p part) updating() string {
	switch {
	case p.count == nil:
	// Its controller has not taken up the last change yet, or the Deployment is gone.
	case p.count.UpdatedReplicas == nil:
		return fmt.Sprintf("%s: its updated %s are not reported yet", p.name, p.unit)
	case *p.count.UpdatedReplicas < ptr.Deref(p.count.DesiredReplicas, 0):
		return fmt.Sprintf("%s: %d of %d %s updated", p.name, *p.count.UpdatedReplicas, ptr.Deref(p.count.DesiredReplicas, 0), p.unit)
	}
	return ""
}

func (p part) notAt(target string) string {
	if p.step == "" || p.version == target {
		return ""
	}
	return fmt.Sprintf("%s (%s)", p.name, cmp.Or(p.version, "no version"))
}

// carries says that the part is of the granted revision, or of the running one, by which it was made during a hold.
func (p part) carries(granted, running string) bool {
	return p.revision == granted || p.revision == running
}

func (p part) notOf(granted, running string) string {
	if !p.made || p.carries(granted, running) {
		return ""
	}
	return p.name
}

func (p part) notOn(target lodiav1alpha1.DatastoreClassGeneration) string {
	if p.class == nil || p.class.DatastoreClassGeneration == target {
		return ""
	}
	return fmt.Sprintf("%s: runs DatastoreClass %s generation %d, not %s", p.name, p.class.Name, p.class.Generation, classGeneration(p.class, target))
}

// each are the texts that say gives of the parts, without the empty ones.
func (f facts) each(say func(part) string) []string {
	var out []string
	for _, p := range f.parts() {
		if text := say(p); text != "" {
			out = append(out, text)
		}
	}
	return out
}

func (f facts) allAt(target string) bool {
	return len(f.each(func(p part) string { return p.notAt(target) })) == 0
}

// rolling is all that keeps the change c from being done.
func (f facts) rolling(c change, granted string) []string {
	together := func(what string, parts []string) []string {
		if len(parts) == 0 {
			return nil
		}
		return []string{what + " yet: " + strings.Join(parts, ", ")}
	}
	return slices.Concat(
		f.each(part.updating), issuerStep(f.cp),
		together("not at "+c.target, f.each(func(p part) string { return p.notAt(c.target) })),
		together("not of operator revision "+granted, f.each(func(p part) string { return p.notOf(granted, f.revision) })),
		f.each(func(p part) string { return p.notOn(c.class) }),
	)
}

func issuerStep(cp *lodiav1alpha1.ControlPlane) []string {
	issuers := cp.Status.ServiceAccount.Issuers
	stepping := workloads.SteppingIssuers(issuers)
	if len(stepping) == 0 {
		return nil
	}
	return []string{fmt.Sprintf("kube-apiserver: a change of ServiceAccount issuer is under way, %s signing beside %s", issuers[0].URL, strings.Join(stepping, ", "))}
}

// ran is status.operatorRevision once granted is: the write that grants another revision takes the last one out.
// An owner's edit that rolls after it is no part of the release.
func (f facts) ran(granted string) string {
	if f.cp.Status.OperatorRevision == granted {
		return granted
	}
	for _, p := range f.parts() {
		if !p.made || !p.carries(granted, f.revision) || p.updating() != "" {
			return ""
		}
	}
	return granted
}
