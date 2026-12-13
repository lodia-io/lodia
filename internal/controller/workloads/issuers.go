// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	publicdiscovery "go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/statusapply"
)

const (
	// issuerKept is how long an issuer stays accepted after it stopped
	// signing: 8760 hours, the limit that lodia-signer tells kube-apiserver and
	// the most the schema takes in service-account-max-token-expiration, and a day
	// for kube-apiserver's leeway on exp and the stamp's lateness.
	issuerKept = 8784 * time.Hour
	// maxIssuers is the most entries a change of issuer leaves the list at.
	maxIssuers = 10
	// maxIssuerLength is the MaxLength of status.serviceAccount.issuers[].url.
	maxIssuerLength = 512

	issuerFlag = "service-account-issuer"
)

// defaultIssuer is the ServiceAccount issuer of a ControlPlane that asks for
// none, and the one audience of its API: kubeadm's.
func defaultIssuer(cp *lodiav1alpha1.ControlPlane) string {
	return "https://kubernetes.default.svc." + string(cp.Spec.Networking.ClusterDomain)
}

// wantedIssuer is the issuer the spec asks for: serviceAccount.issuer; under
// discovery Public the issuer under url, none while url is empty; the default
// otherwise.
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

// templateIssuers are the ServiceAccount issuers d's kube-apiserver accepts,
// the one it signs with first, each once, but one longer than status takes,
// which only a hand edit writes.
func templateIssuers(d *appsv1.Deployment) []string {
	out := []string{}
	i := slices.IndexFunc(d.Spec.Template.Spec.Containers, func(c corev1.Container) bool { return c.Name == apiServer })
	if i < 0 {
		return out
	}
	for _, arg := range d.Spec.Template.Spec.Containers[i].Command {
		if url, ok := strings.CutPrefix(arg, "--"+issuerFlag+"="); ok && url != "" && len(url) <= maxIssuerLength && !slices.Contains(out, url) {
			out = append(out, url)
		}
	}
	return out
}

// rolledOutWhole says whether every replica of d runs its template and is
// available, and no pod of an older template exists, a terminating one
// included. A missing count is none: the gate that gives it,
// DeploymentReplicaSetTerminatingReplicas, is on by default from 1.35, the
// oldest minor the chart installs on.
func rolledOutWhole(d *appsv1.Deployment) bool {
	s := d.Status
	return s.ObservedGeneration >= d.Generation && s.UpdatedReplicas >= ptr.Deref(d.Spec.Replicas, 1) && s.Replicas <= s.UpdatedReplicas &&
		s.AvailableReplicas >= s.UpdatedReplicas && ptr.Deref(s.TerminatingReplicas, 0) == 0
}

// issuerInputs are what a pass decides the ServiceAccount issuers from.
type issuerInputs struct {
	// status is status.serviceAccount.issuers as the pass read it live.
	status []lodiav1alpha1.ServiceAccountIssuer
	// stored is the API server's Deployment as the API server holds it,
	// while this ControlPlane controls it, nil otherwise.
	stored *appsv1.Deployment
	wanted string
	// unset is the issuer that signs first with neither status nor a stored
	// Deployment while none is wanted.
	unset string
	url   string
	// jwt are the issuer URLs of the spec's JWT authenticators.
	jwt []string
	// unpublished says that the wanted issuer is the public one and the
	// discovery server does not serve its documents.
	unpublished bool
	// documents says why the discovery documents of the public issuer are
	// not served, empty while they are or none is wanted.
	documents string
	held      bool
	revision  string
	now       time.Time
}

// issuers is what a pass decides of the ServiceAccount issuers
// (docs/decisions/service-account-issuer.md).
type issuers struct {
	in issuerInputs
	// list is the list the pass works from, status joined with the stored
	// template's, the template's in its order, the one it signs with first,
	// then status's others; neither the first nor the wanted issuer carries a
	// time.
	list   []lodiav1alpha1.ServiceAccountIssuer
	stored []string
	// render is what the pass renders, the signing one first.
	render []string
	// checked is the list the authentication configuration is validated
	// against and counted: render, and on a held pass what the grant's first
	// pass would render.
	checked []string
	// full says that a change needs an issuer past maxIssuers, and leaves
	// when the first entry the count holds may leave, zero while none has
	// stopped signing.
	full   bool
	leaves time.Time
	// requeue is how soon an entry the pass waits on may leave, 0 for none.
	requeue time.Duration
}

// planIssuers decides the render: while the stored template does not accept
// the wanted issuer, it accepts it after the signing one, a public one once
// the discovery server serves its documents; once it does and its rollout is
// done, the wanted issuer signs. An entry that may leave leaves the
// render only on a pass that writes the template for a reason of its own,
// one that takes a newly granted revision, accepts the wanted issuer or
// drops one a JWT authenticator names, and never enters it while the stored
// template lacks it. A held pass takes no step and prunes nothing, and is
// checked against what the grant's first pass, which takes a new revision,
// would render.
func planIssuers(in issuerInputs) *issuers {
	p := &issuers{in: in, list: in.list()}
	if in.stored != nil {
		p.stored = templateIssuers(in.stored)
	}
	signing := p.list[0].URL
	accepts := slices.Contains(p.stored, in.wanted)
	incoming := in.wanted != "" && in.wanted != signing && !accepts && !in.unpublished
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
	if in.held {
		p.render, p.checked = p.rendered(false, false), grant
		return p
	}
	newRevision := in.stored == nil || in.stored.Annotations[lodiav1alpha1.OperatorRevisionAnnotation] != in.revision
	p.render = p.rendered(newRevision || incoming || named, incoming)
	if signs {
		p.render = signingFirst(p.render, in.wanted)
	}
	p.checked = p.render
	return p
}

// list is the list a pass works from: the stored template's issuers, the
// first signing, with status's times, then status's others; with no stored
// template status, whose first signs; with neither the wanted issuer, or the
// unset one with none wanted. The wanted issuer, chosen again, loses its
// time.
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

// rendered is the list's issuers without those that may leave, but for those
// the stored template accepts while prune is false, with the wanted issuer
// after the first while incoming.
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

// firstLeave is when the first entry of the list that stopped signing and
// may not leave yet may leave, zero while none has.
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

// accepted are the issuers a replica of the API server may accept while the
// pass runs: those it renders, the stored template's and status's.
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

// left is status.serviceAccount.issuers after a pass that leaves the API
// server's Deployment as d, nil while none exists: d's issuers, the first
// without a time, then status's others d lacks, each until it may leave and
// d has rolled out; once d has, every entry without a time but the first and
// the wanted issuer stopped signing now.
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

// listedIssuers are the issuers status.serviceAccount lists, the signing one
// first, or, while it lists none, the one a ControlPlane's first render signs
// with.
func listedIssuers(cp *lodiav1alpha1.ControlPlane, url string) []string {
	var out []string
	for _, e := range (issuerInputs{status: cp.Status.ServiceAccount.Issuers, wanted: wantedIssuer(cp, url), unset: defaultIssuer(cp)}).list() {
		out = append(out, e.URL)
	}
	return out
}

// readIssuers reads what a pass decides the ServiceAccount issuers from:
// status as cp holds it, read live, and the API server's Deployment read live.
func (r *Reconciler) readIssuers(ctx context.Context, cp *lodiav1alpha1.ControlPlane, now time.Time) (issuerInputs, error) {
	stored, err := r.confirmed(ctx, cp, apiServer)
	if err != nil {
		return issuerInputs{}, fmt.Errorf("read Deployment %s: %w", deploymentName(cp.Name, apiServer), err)
	}
	var jwt []string
	if a := cp.Spec.APIServer; a != nil && a.Authentication != nil {
		for _, j := range a.Authentication.JWT {
			jwt = append(jwt, j.Issuer.URL)
		}
	}
	return issuerInputs{
		status: cp.Status.ServiceAccount.Issuers, stored: stored, wanted: wantedIssuer(cp, r.DiscoveryURL), unset: defaultIssuer(cp),
		url: r.DiscoveryURL, jwt: jwt, held: r.held(cp), revision: r.Revision, now: now,
	}, nil
}

// notes is c, APIServerReady as a pass built it, with what the issuers
// list leaves it at the end of its message, each a sentence of its own that
// starts with issuerNote: the issuers pending, whose JWT authenticators the
// pass leaves out of the file it writes, and an issuer step under way, each
// of which also keeps c at the generation it describes, and the two reasons
// that hold nothing, DiscoveryUnsupported and TooManyIssuers, the first of
// which is c's reason while c would read Ready. A note a condition kept as it
// is carries from an earlier pass is replaced, but that of the issuers
// pending stays while decided is false, on a pass that returned before it
// decided them.
func (p *issuers) notes(cp *lodiav1alpha1.ControlPlane, c metav1.Condition, list []lodiav1alpha1.ServiceAccountIssuer, d *appsv1.Deployment, pending []string, decided bool) metav1.Condition {
	var notes []string
	if i := strings.Index(c.Message, "; "+issuerNote); i >= 0 {
		if carried, _, _ := strings.Cut(c.Message[i+2:], "; "+issuerNote); !decided && strings.Contains(carried, keepsOut) {
			notes = append(notes, carried)
		}
		c.Message = c.Message[:i]
	}
	if len(pending) > 0 {
		notes = append(notes, issuerNote+" "+strings.Join(pending, ", ")+keepsOut+terminating(p.in.stored))
	}
	stepping := len(contract.SteppingIssuers(list)) > 0
	if stepping || len(notes) > 0 {
		if c.ObservedGeneration == 0 {
			c.ObservedGeneration = cp.Generation
		}
		c.ObservedGeneration = min(c.ObservedGeneration, statusapply.Described(cp, c.Type))
	}
	if stepping {
		note := issuerNote + " " + list[0].URL + " signs once kube-apiserver has rolled out on every replica"
		if p.in.wanted != "" && list[0].URL != p.in.wanted {
			note = issuerNote + " " + p.in.wanted + " signs after two rollouts of kube-apiserver, the first to accept it on every replica"
		}
		notes = append(notes, note+terminating(d))
	}
	var reasons []string
	for _, unserved := range []string{p.unserved(cp), p.in.documents} {
		if unserved != "" {
			notes, reasons = append(notes, unserved), append(reasons, lodiav1alpha1.ReasonDiscoveryUnsupported)
		}
	}
	if p.full {
		note := fmt.Sprintf("%s stays %s, not %s: the API server accepts %d, and a change of issuer adds none past %d", issuerNote, p.list[0].URL, p.in.wanted, len(p.checked), maxIssuers)
		if !p.leaves.IsZero() {
			note += ", until the first that stopped signing may leave at " + p.leaves.UTC().Format(time.RFC3339)
		}
		notes, reasons = append(notes, note), append(reasons, lodiav1alpha1.ReasonTooManyIssuers)
	}
	if len(notes) == 0 {
		return c
	}
	if c.Status == metav1.ConditionTrue && c.Reason == lodiav1alpha1.ReasonReady && len(reasons) > 0 {
		c.Reason = reasons[0]
	}
	c.Message += "; " + strings.Join(notes, "; ")
	return c
}

const (
	issuerNote = "the ServiceAccount issuer"
	keepsOut   = " keeps out the JWT authenticators of spec.apiServer.authentication with that issuer until no replica of the API server accepts it"
)

// terminating counts the replicas of d, the API server's Deployment, of an
// older template that terminate, empty for none.
func terminating(d *appsv1.Deployment) string {
	if d == nil || ptr.Deref(d.Status.TerminatingReplicas, 0) <= 0 {
		return ""
	}
	return fmt.Sprintf(", and %d replicas of an older template terminate", *d.Status.TerminatingReplicas)
}

// unserved says why the public discovery of the issuer the spec asks for is
// not what the API server signs with, empty while it is or none is asked
// for: discovery Public under an operator with no URL, or a signing issuer
// under another URL than the operator's, after a change of URL until the
// wanted issuer signs.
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
