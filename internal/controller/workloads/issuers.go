// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	publicdiscovery "go.lodia.io/lodia/internal/discovery"
)

const (
	// issuerKept is the longest life of a token, and a day for kube-apiserver's leeway on exp and a late stamp.
	// The limit is 8760 hours: lodia-signer tells it to kube-apiserver, and the schema takes no more.
	issuerKept = 8784 * time.Hour
	// maxIssuers is the most to which a change of issuer may bring the list.
	maxIssuers = 10
	// maxIssuerLength is the MaxLength of status.serviceAccount.issuers[].url.
	maxIssuerLength = 512

	issuerFlag    = "service-account-issuer"
	advertiseFlag = "advertise-address"
)

// defaultIssuer is kubeadm's. It is the API's audience, whatever the issuer is.
func defaultIssuer(cp *lodiav1alpha1.ControlPlane) string {
	return "https://kubernetes.default.svc." + string(cp.Spec.Networking.ClusterDomain)
}

func wantedIssuer(cp *lodiav1alpha1.ControlPlane, url string) string {
	sa := ptr.Deref(cp.Spec.ServiceAccount, lodiav1alpha1.ServiceAccount{})
	switch {
	case sa.Issuer != "":
		return sa.Issuer
	case sa.Discovery != lodiav1alpha1.ServiceAccountDiscoveryPublic:
		return defaultIssuer(cp)
	case url == "":
		return ""
	}
	return publicdiscovery.Issuer(url, string(cp.UID))
}

// templateIssuers begin with the one that signs.
func templateIssuers(d *appsv1.Deployment) []string {
	out := []string{}
	for _, url := range flagsOf(d, issuerFlag) {
		// Only an edit by hand makes one that is longer than status takes.
		if url != "" && len(url) <= maxIssuerLength && !slices.Contains(out, url) {
			out = append(out, url)
		}
	}
	return out
}

// rolledOutWhole also waits for the last pod of an older template to be gone, one that terminates included.
// A missing count is none: the gate that gives it, DeploymentReplicaSetTerminatingReplicas, is on by default from 1.35, the oldest minor that the chart installs on.
func rolledOutWhole(d *appsv1.Deployment) bool {
	return complete(d) && ptr.Deref(d.Status.TerminatingReplicas, 0) == 0
}

// complete says that every replica of the template is available, and that no older pod is left but one that terminates.
func complete(d *appsv1.Deployment) bool {
	s := d.Status
	return s.ObservedGeneration >= d.Generation && s.UpdatedReplicas >= ptr.Deref(d.Spec.Replicas, 1) && s.Replicas <= s.UpdatedReplicas &&
		s.AvailableReplicas >= s.UpdatedReplicas
}

// endsIn is how long at most the last pod of an older template may still take a new connection.
// The rollout progresses for the last time as that pod begins to terminate, and a later eviction leaves lastUpdateTime as it is
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/deployment/progress.go#L57-L74).
func endsIn(d *appsv1.Deployment, now time.Time) time.Duration {
	if at := progressedAt(d); !at.IsZero() && ptr.Deref(d.Status.TerminatingReplicas, 0) > 0 {
		return max(0, at.Add(contract.PodsEndWithin).Sub(now))
	}
	return 0
}

func progressedAt(d *appsv1.Deployment) time.Time {
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentProgressing {
			return c.LastUpdateTime.Time
		}
	}
	return time.Time{}
}

type issuerInputs struct {
	// status is status.serviceAccount.issuers.
	status []lodiav1alpha1.ServiceAccountIssuer
	// stored is the API server's Deployment, and nil while this ControlPlane controls none.
	stored *appsv1.Deployment
	wanted string
	// unset signs in a new tenant for which no issuer is wanted.
	unset string
	url   string
	// jwt are the issuer URLs of the spec's JWT authenticators.
	jwt []string
	// unpublished says that the public issuer is wanted and its documents are not served.
	unpublished bool
	// documents says why the documents of a public issuer are not served.
	documents string
	held      bool
	revision  string
	now       time.Time
}

// issuers is what a pass decides of the ServiceAccount issuers (docs/decisions/service-account-issuer.md).
type issuers struct {
	in     issuerInputs
	list   []lodiav1alpha1.ServiceAccountIssuer
	stored []string
	render []string
	// checked is render, and on a held pass what its grant would render.
	// The authentication configuration is validated against it.
	checked []string
	// full says that a change waits for a place in the list, and leaves when the first entry may go.
	full   bool
	leaves time.Time
	// requeue is how soon an entry may go that the pass waits for.
	requeue time.Duration
}

func planIssuers(in issuerInputs) *issuers {
	p := &issuers{in: in, list: in.list()}
	if in.stored != nil {
		p.stored = templateIssuers(in.stored)
	}
	signing := p.list[0].URL
	accepts := slices.Contains(p.stored, in.wanted)
	// The first step: every replica has to accept the issuer before one signs.
	incoming := in.wanted != "" && in.wanted != signing && !accepts && !in.unpublished
	// The second, once no replica is left that would refuse its tokens.
	signs := in.wanted != "" && in.wanted != signing && accepts && rolledOutWhole(in.stored)
	if incoming && len(p.rendered(true, true)) > maxIssuers {
		p.full, incoming = true, false
		p.leaves = p.firstLeave()
		if !p.leaves.IsZero() {
			p.requeue = p.leaves.Sub(in.now)
		}
	}
	named := false
	for _, e := range p.list {
		if !slices.Contains(in.jwt, e.URL) || e.StoppedSigningTime == nil {
			continue
		}
		if p.mayLeave(e) {
			named = named || slices.Contains(p.stored, e.URL)
		} else if leave := leavesAt(e).Sub(in.now); p.requeue == 0 || leave < p.requeue {
			p.requeue = leave
		}
	}
	grant := p.rendered(true, incoming)
	if signs {
		grant = signingFirst(grant, in.wanted)
	}
	// A held pass takes no step.
	if in.held {
		p.render, p.checked = p.rendered(false, false), grant
		return p
	}
	newRevision := in.stored == nil || in.stored.Annotations[lodiav1alpha1.OperatorRevisionAnnotation] != in.revision
	// An issuer that may leave is no reason to restart by itself. It goes with one of these.
	p.render = p.rendered(newRevision || incoming || named, incoming)
	if signs {
		p.render = signingFirst(p.render, in.wanted)
	}
	p.checked = p.render
	return p
}

// list follows the stored template, which is what the API server accepts, and takes the times from status.
// The others of status come after: some replica may accept them still. The first signs.
func (in issuerInputs) list() []lodiav1alpha1.ServiceAccountIssuer {
	var out []lodiav1alpha1.ServiceAccountIssuer
	if in.stored != nil {
		for _, url := range templateIssuers(in.stored) {
			e := lodiav1alpha1.ServiceAccountIssuer{URL: url}
			if i := slices.IndexFunc(in.status, func(s lodiav1alpha1.ServiceAccountIssuer) bool { return s.URL == url }); i >= 0 {
				e.StoppedSigningTime = in.status[i].StoppedSigningTime
			}
			out = append(out, e)
		}
	}
	for _, s := range in.status {
		if !slices.ContainsFunc(out, func(e lodiav1alpha1.ServiceAccountIssuer) bool { return e.URL == s.URL }) {
			out = append(out, *s.DeepCopy())
		}
	}
	if len(out) == 0 {
		out = []lodiav1alpha1.ServiceAccountIssuer{{URL: cmp.Or(in.wanted, in.unset)}}
	}
	out[0].StoppedSigningTime = nil
	for i := range out {
		// Wanted again, an issuer loses the time at which it stopped.
		if out[i].URL == in.wanted {
			out[i].StoppedSigningTime = nil
		}
	}
	return out
}

func leavesAt(e lodiav1alpha1.ServiceAccountIssuer) time.Time {
	return e.StoppedSigningTime.Add(issuerKept)
}

func (p *issuers) mayLeave(e lodiav1alpha1.ServiceAccountIssuer) bool {
	return e.StoppedSigningTime != nil && !p.in.now.Before(leavesAt(e)) && e.URL != p.in.wanted
}

// rendered leaves out an issuer that may leave.
// Without prune it keeps one that the stored template has, since to take it out restarts the API server.
func (p *issuers) rendered(prune, incoming bool) []string {
	var out []string
	for _, e := range p.list {
		if p.mayLeave(e) && (prune || !slices.Contains(p.stored, e.URL)) || incoming && e.URL == p.in.wanted {
			continue
		}
		out = append(out, e.URL)
	}
	if incoming {
		out = slices.Insert(out, 1, p.in.wanted)
	}
	return out
}

func signingFirst(list []string, url string) []string {
	return append([]string{url}, slices.DeleteFunc(slices.Clone(list), func(u string) bool { return u == url })...)
}

func (p *issuers) firstLeave() time.Time {
	var soonest time.Time
	for _, e := range p.list {
		if e.StoppedSigningTime == nil || p.mayLeave(e) {
			continue
		}
		if leave := leavesAt(e); soonest.IsZero() || leave.Before(soonest) {
			soonest = leave
		}
	}
	return soonest
}

// accepted are all the issuers that some replica may accept while the pass runs.
func (p *issuers) accepted() []string {
	out := slices.Clone(p.checked)
	for _, url := range p.stored {
		if !slices.Contains(out, url) {
			out = append(out, url)
		}
	}
	for _, e := range p.in.status {
		if !slices.Contains(out, e.URL) {
			out = append(out, e.URL)
		}
	}
	return out
}

// left is status.serviceAccount.issuers after a pass that leaves the API server's Deployment as d.
// Until d has rolled out no issuer is stamped as stopped and none goes, since an older replica still signs and accepts by its own template.
func (p *issuers) left(d *appsv1.Deployment) []lodiav1alpha1.ServiceAccountIssuer {
	if d == nil {
		return p.in.status
	}
	template := templateIssuers(d)
	done := rolledOutWhole(d)
	timeOf := func(url string) *metav1.Time {
		if i := slices.IndexFunc(p.list, func(e lodiav1alpha1.ServiceAccountIssuer) bool { return e.URL == url }); i >= 0 {
			return p.list[i].StoppedSigningTime.DeepCopy()
		}
		return nil
	}
	var out []lodiav1alpha1.ServiceAccountIssuer
	for _, url := range template {
		out = append(out, lodiav1alpha1.ServiceAccountIssuer{URL: url, StoppedSigningTime: timeOf(url)})
	}
	for _, e := range p.list {
		if slices.Contains(template, e.URL) || done && p.mayLeave(e) {
			continue
		}
		out = append(out, *e.DeepCopy())
	}
	if done {
		stamp := metav1.NewTime(p.in.now).Rfc3339Copy()
		for i := 1; i < len(out); i++ {
			if out[i].StoppedSigningTime == nil && out[i].URL != p.in.wanted {
				out[i].StoppedSigningTime = stamp.DeepCopy()
			}
		}
	}
	return out
}

func listedIssuers(cp *lodiav1alpha1.ControlPlane, url string) []string {
	var out []string
	for _, e := range (issuerInputs{status: cp.Status.ServiceAccount.Issuers, wanted: wantedIssuer(cp, url), unset: defaultIssuer(cp)}).list() {
		out = append(out, e.URL)
	}
	return out
}

// SteppingIssuers are the issuers that a change under way brings in, or takes the signing from
// (docs/decisions/service-account-issuer.md).
func SteppingIssuers(list []lodiav1alpha1.ServiceAccountIssuer) []string {
	var out []string
	for i := 1; i < len(list); i++ {
		if list[i].StoppedSigningTime == nil {
			out = append(out, list[i].URL)
		}
	}
	return out
}

func (p *Parts) issuerInputs(cp *lodiav1alpha1.ControlPlane, stored *appsv1.Deployment, now time.Time) issuerInputs {
	var jwt []string
	if a := cp.Spec.APIServer; a != nil && a.Authentication != nil {
		for _, j := range a.Authentication.JWT {
			jwt = append(jwt, j.Issuer.URL)
		}
	}
	return issuerInputs{
		status: cp.Status.ServiceAccount.Issuers, stored: stored, wanted: wantedIssuer(cp, p.DiscoveryURL), unset: defaultIssuer(cp),
		url: p.DiscoveryURL, jwt: jwt, held: p.Held(cp), revision: p.Revision, now: now,
	}
}

// notes are what there is to say of the issuers in APIServerReady, once list is what the API server is left with, and d its Deployment.
func (p *issuers) notes(cp *lodiav1alpha1.ControlPlane, list []lodiav1alpha1.ServiceAccountIssuer, d *appsv1.Deployment, pending []string) []metav1.Condition {
	var notes []metav1.Condition
	if len(pending) > 0 {
		notes = append(notes, metav1.Condition{Message: issuerNote + " " + strings.Join(pending, ", ") +
			" keeps out the JWT authenticators of spec.apiServer.authentication with that issuer until no replica of the API server accepts it" + terminating(p.in.stored)})
	}
	if len(SteppingIssuers(list)) > 0 {
		note := issuerNote + " " + list[0].URL + " signs once kube-apiserver has rolled out on every replica"
		if p.in.wanted != "" && list[0].URL != p.in.wanted {
			note = issuerNote + " " + p.in.wanted + " signs after two rollouts of kube-apiserver, the first to accept it on every replica"
		}
		notes = append(notes, metav1.Condition{Message: note + terminating(d)})
	}
	for _, unserved := range []string{p.unserved(cp), p.in.documents} {
		if unserved != "" {
			notes = append(notes, metav1.Condition{Reason: lodiav1alpha1.ReasonDiscoveryUnsupported, Message: unserved})
		}
	}
	if p.full {
		note := fmt.Sprintf("%s stays %s, not %s: the API server accepts %d, and a change of issuer adds none past %d", issuerNote, p.list[0].URL, p.in.wanted, len(p.checked), maxIssuers)
		if !p.leaves.IsZero() {
			note += ", until the first that stopped signing may leave at " + p.leaves.UTC().Format(time.RFC3339)
		}
		notes = append(notes, metav1.Condition{Reason: lodiav1alpha1.ReasonTooManyIssuers, Message: note})
	}
	return notes
}

const issuerNote = "the ServiceAccount issuer"

func terminating(d *appsv1.Deployment) string {
	if d == nil || ptr.Deref(d.Status.TerminatingReplicas, 0) <= 0 {
		return ""
	}
	return fmt.Sprintf(", and pods of an older template still terminate (%d)", *d.Status.TerminatingReplicas)
}

func (p *issuers) unserved(cp *lodiav1alpha1.ControlPlane) string {
	if ptr.Deref(cp.Spec.ServiceAccount, lodiav1alpha1.ServiceAccount{}).Discovery != lodiav1alpha1.ServiceAccountDiscoveryPublic {
		return ""
	}
	signing, url := p.list[0].URL, p.in.url
	if url == "" {
		return fmt.Sprintf("%s stays %s: spec.serviceAccount.discovery is Public, and the operator has no discovery.url", issuerNote, signing)
	}
	base, ok := strings.CutSuffix(signing, "/"+string(cp.UID))
	if !ok || signing == p.in.wanted || publicdiscovery.ValidateURL(base) != nil {
		return ""
	}
	return fmt.Sprintf("%s %s is under the discovery URL %s, not the operator's %s, which serves no document for it, until %s signs", issuerNote, signing, base, url, p.in.wanted)
}
