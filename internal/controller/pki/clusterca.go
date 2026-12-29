// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/versions"
)

const (
	// clusterGrace is absentGrace where the key of the cluster CA is lost: it can be lowered later, and never raised.
	clusterGrace int64 = 30 * 24 * 60 * 60
	// joinWithin is how long after its look at cluster-info a node may still be joining.
	joinWithin = 15 * time.Minute
	// rootCAWithin is how long after its start the controller manager may take to publish kube-root-ca.crt.
	rootCAWithin = 2 * time.Minute
)

type clusterFacts struct {
	// open is the queue's.
	open bool
	// first says that the ControlPlane has had no Etcd yet, so that no node and no kubeconfig trusts a CA of it.
	first bool
	// written says that the kubeconfigs of the components hold what the bundle holds, and taken that the tenant does.
	written, taken bool
	// shown says that every server of the control plane shows a certificate of the CA.
	shown bool
}

func (rec record) clusterStep(told set, w *wish, f clusterFacts, now time.Time, issue func(there set) (*certs.Certificate, error)) (record, error) {
	if f.first {
		if !rec.clusterStarts(told, w, f) {
			return rec, nil
		}
		next, err := issue(rec.trusted().with(told...))
		return record{authority: authority{own: next}, uids: w.uids}, err
	}
	behind := len(rec.replaced) > 0 && len(told) > 0 && !told.has(rec.own.Cert)
	rec = rec.beside(told)
	if rec.clusterStarts(told, w, f) {
		begun, err := rec.begin(*w, told, issue)
		if err == nil && begun.clusterSigns(told, now) {
			begun.grace = nil
		}
		return begun, err
	}
	if rec.own == nil {
		return rec, nil
	}
	if behind {
		// Whoever joined since then does not know the CA.
		rec.since = time.Time{}
	}
	written := f.written && told.same(rec.trusted())
	switch signs := rec.clusterSigns(told, now); {
	case written && signs && f.shown:
		rec.authority = rec.drop()
	case written && f.taken && !signs && rec.since.IsZero():
		rec.grace, rec.since = shorter(rec.grace, new(clusterGrace)), now.Add(joinWithin).UTC().Truncate(time.Second)
	}
	return rec, nil
}

func (rec record) clusterStarts(told set, w *wish, f clusterFacts) bool {
	switch {
	case w == nil:
		return false
	case rec.own == nil:
		return w.anew
	}
	return !f.open && (f.first || rec.starts(told))
}

// clusterSigns says whether the CA signs what the servers show.
// Without a link nobody can be asked whether they trust it, so the grace has to be over
// (docs/decisions/the-cluster-ca-waits-for-no-node.md).
// Whoever trusts a younger CA has been told this one, too.
func (rec record) clusterSigns(told set, now time.Time) bool {
	older := slices.ContainsFunc(rec.replaced, func(c *x509.Certificate) bool { return rec.own.Cert.NotBefore.After(c.NotBefore) })
	return rec.signs(told, !older || !rec.since.IsZero() && !now.Before(rec.graceEnd()), now)
}

// keeps says whether a server goes on with the certificate that it has, and that is not of the CA.
// Of its names only those in hosts count, the addresses of the endpoint: without one of them everybody is refused in any case.
func (rec record) keeps(leaf *x509.Certificate, told set, hosts []string, now time.Time) bool {
	return !rec.clusterSigns(told, now) && now.Before(leavesBefore(leaf)) &&
		!slices.ContainsFunc(hosts, func(host string) bool { return host != "" && leaf.VerifyHostname(host) != nil })
}

// leavesBefore is when a certificate that cannot be renewed gives way, early enough for the next one to arrive.
func leavesBefore(leaf *x509.Certificate) time.Time {
	return leaf.NotAfter.Add(-contract.KubeconfigDrain)
}

type clusterLeaf struct {
	secret  lodiav1alpha1.Secret
	profile certs.Profile
	hosts   []string
}

func (t *tenant) clusterLeaves() []clusterLeaf {
	leaves := []clusterLeaf{{lodiav1alpha1.APIServerKubeletClientSecret, certs.Profile{CommonName: "kube-apiserver-kubelet-client", Organizations: []string{contract.KubeletAPIAdminsGroup}, Usages: clientAuth}, nil}}
	if t.apiServerHost != "" {
		leaves = append(leaves,
			clusterLeaf{lodiav1alpha1.APIServerServingSecret, t.servingProfile(), []string{t.apiServerHost, t.cp.Status.Endpoint.InCluster.Host}},
			clusterLeaf{lodiav1alpha1.KonnectivityServerSecret, t.konnectivityProfile(), []string{t.konnectivityHost}})
	}
	if t.tunnelHost != "" {
		leaves = append(leaves, clusterLeaf{lodiav1alpha1.TunnelServingSecret, t.tunnelServingProfile(), []string{t.tunnelHost}})
	}
	return leaves
}

func roots(s *corev1.Secret) set {
	bundle, _ := certs.ParseCerts(data(s, lodiav1alpha1.CACertKey))
	return bundle
}

// clusterTold are the cluster CAs that the others are told to trust: those of the bundle, and where that is lost those of the components' kubeconfigs.
func (t *tenant) clusterTold() set {
	if bundle := roots(t.existing[t.secret(lodiav1alpha1.CABundleSecret)]); len(bundle) > 0 {
		return bundle
	}
	var out set
	for _, k := range kubeconfigs {
		out = out.with(roots(t.existing[t.secret(k.secret)])...)
	}
	return out
}

func (t *tenant) clusterWritten() bool {
	bundle := roots(t.existing[t.secret(lodiav1alpha1.CABundleSecret)])
	return len(bundle) > 0 && !slices.ContainsFunc(kubeconfigs, func(k kubeconfig) bool {
		return !k.embed && !roots(t.existing[t.secret(k.secret)]).same(bundle)
	})
}

// clusterTaken says whether cluster-info and kube-root-ca.crt in the tenant hold the bundle, which Tenant reports.
func (t *tenant) clusterTaken() bool {
	addons := t.cp.Status.Addons
	return addons != nil && follows(addons.ClusterCATime, t.existing[t.secret(lodiav1alpha1.CABundleSecret)])
}

// clusterShown is when every server shows a certificate of ca, and zero while one has none of it, or has yet to restart for it.
func (t *tenant) clusterShown(ca *x509.Certificate) time.Time {
	var secrets []lodiav1alpha1.Secret
	for _, l := range t.clusterLeaves() {
		secrets = append(secrets, l.secret)
	}
	if !t.konnectivityRestarted() {
		return time.Time{}
	}
	return t.shown(ca, secrets...)
}

// konnectivityRestarted says whether konnectivity-server, which runs beside the API server, has read the certificate that its Secret holds.
// @todo: goes once every konnectivity-server that a tenant can run reloads its certificate (todo.md).
func (t *tenant) konnectivityRestarted() bool {
	apiServer := t.components().APIServer
	images, _ := versions.For(apiServer.Version)
	if a := t.cp.Spec.Addons; a != nil && a.Konnectivity != nil {
		images = versions.PinKonnectivity(images, a.Konnectivity.Version)
	}
	return images.KonnectivityReloads() || restartedFor(apiServer, t.existing[t.secret(lodiav1alpha1.KonnectivityServerSecret)])
}

func (t *tenant) components() lodiav1alpha1.ComponentsStatus {
	if c := t.cp.Status.Components; c != nil {
		return *c
	}
	return lodiav1alpha1.ComponentsStatus{}
}

func restartedFor(component lodiav1alpha1.ComponentStatus, s *corev1.Secret) bool {
	return s != nil && component.RestartTime != nil && !component.RestartTime.Time.Before(contract.RestartTime(s.Annotations))
}

// clusterCA takes the record of the cluster CA a step on, before anything that is derived from it is written.
func (r *Part) clusterCA(ctx context.Context, t *tenant) error {
	rec, asked := t.asks(clusterCA, lodiav1alpha1.CABundleSecret, &t.clusterQueue)
	facts := clusterFacts{open: t.clusterQueue.open, first: !t.seen.HadEtcd, written: t.clusterWritten(), taken: t.clusterTaken()}
	if rec.own != nil {
		shown := t.clusterShown(rec.own.Cert)
		facts.shown = come(shown, t.now)
		if len(rec.replaced) > 0 {
			t.wakeAt(shown)
		}
	}
	rec, err := rec.clusterStep(t.clusterTold(), asked, facts, t.now, r.newCA(t, clusterCA))
	if err != nil {
		return err
	}
	if !rec.since.IsZero() {
		t.wakeAt(rec.since)
		t.wakeAt(rec.graceEnd())
	}
	t.cluster = rec
	return r.applyRecord(ctx, t, clusterCA, rec)
}

// clusterRecord is the cluster CA's record as it counts, and lost where an old copy lies in its place.
func (t *tenant) clusterRecord() record {
	rec := readRecord(t.existing[t.name("cakey-"+clusterCA)])
	if !t.seen.HadEtcd {
		return rec
	}
	return rec.beside(t.clusterTold())
}

func (r *Part) applyClusterLeaf(ctx context.Context, t *tenant, l clusterLeaf) error {
	name, ca := t.secret(l.secret), t.cluster.own
	stored := t.existing[name]
	leaf, err := certs.Parse(data(stored, lodiav1alpha1.TLSCertKey), data(stored, lodiav1alpha1.TLSPrivateKeyKey))
	// One that is lost was of the CA before, if there is any.
	ofOwn := len(t.cluster.replaced) == 0
	if err == nil {
		ofOwn = signedBy(leaf.Cert, ca.Cert)
	}
	switch {
	case err == nil && t.current(leaf, ca, l.profile):
		t.wakeAt(certs.RenewalTime(leaf.Cert))
	case err == nil && t.cluster.keeps(leaf.Cert, t.clusterTold(), l.hosts, t.now):
		t.wakeAt(leavesBefore(leaf.Cert))
	default:
		if leaf, err = ca.Issue(l.profile, t.now, r.LeafLifetime); err != nil {
			return err
		}
		t.wakeAt(certs.RenewalTime(leaf.Cert))
	}
	content, err := tlsContent(leaf, leaf.Links...)
	if err != nil {
		return err
	}
	var annotations map[string]string
	switch {
	case l.secret != lodiav1alpha1.APIServerServingSecret:
		annotations = t.restartOnChange(name, content)
	case !ofOwn && len(ca.Links) == 0 && signedBy(leaf.Cert, ca.Cert):
		// Whoever trusts only an older CA is refused from now on, and not once its connection breaks.
		annotations = t.restartTime(stored, true)
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeTLS, content, nil, annotations, false)
	return nil
}

func (r *Part) clusterStands(t *tenant) standing {
	left := t.clusterRecord()
	return standing{
		left:  left,
		waits: func() rotationStatus { return t.clusterWaits(left) },
		stalled: func(o *lodiav1alpha1.CredentialRotation) (string, string) {
			waited := says(o, lodiav1alpha1.ReasonRotationInProgress)
			switch told := t.clusterTold(); {
			case left.own == nil && waited:
				return lodiav1alpha1.ReasonRotationInProgress, t.lostRecord(clusterCA, "the cluster CA")
			case t.clusterQueue.open || t.seen.HadEtcd && len(told) > 0 && !left.starts(told):
				return lodiav1alpha1.ReasonRotationInProgress, t.clusterQueue.turn(left, "the cluster CA")
			case waited || t.writeErr == nil:
				return "", ""
			}
			return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
		},
	}
}

func (t *tenant) clusterWaits(left record) rotationStatus {
	const keyLost = "the key of the old cluster CA is lost, so nodes and kubeconfigs learn of the new one only as they are replaced; "
	name := t.secret(lodiav1alpha1.CABundleSecret)
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonCompleting}}
	if !left.since.IsZero() {
		status.graceEnd = &metav1.Time{Time: left.graceEnd()}
	}
	told := t.clusterTold()
	waits := len(left.replaced) > 0 && !left.clusterSigns(told, t.now)
	switch {
	case waits && left.since.IsZero():
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		status.ready.Message = keyLost + "replace none yet: a date follows once the tenant has " + name + t.clusterBehind()
	case waits && t.now.Before(left.since):
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		status.ready.Message = keyLost + "replace none before " + rfc3339(left.since) + ": one that joins earlier may trust the old one alone"
	case waits:
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = "set spec.health.holdControllerManager to false, then replace every node that joined before " + rfc3339(left.since) + ", and every kubeconfig fetched before it: " + t.clusterCut(left) +
			"; restart what runs beside the cluster with a ComponentCredential and reads its CA once; lower gracePeriodSeconds once all is replaced, see " + lostClusterCA
	case len(left.replaced) > 0:
		status.ready.Message = "the old cluster CA leaves " + name + " once every server of the control plane shows a certificate of the new one"
		if shown := t.clusterShown(left.own.Cert); !shown.IsZero() {
			status.ready.Message += ", at " + rfc3339(shown)
		}
	case !told.same(left.trusted()) || !t.clusterWritten():
		status.ready.Message = "the old cluster CA leaves " + name + " next"
	case !t.clusterTaken():
		status.ready.Message = "the old cluster CA has left " + name + ", and the rotation ends once the tenant has that" + t.clusterBehind()
	default:
		status.completion = &metav1.Time{Time: t.now.UTC()}
		status.ready.Status, status.ready.Reason = metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted
		status.ready.Message = "Lodia hands out the new cluster CA alone; the old one is still trusted by every node that joined before " + rfc3339(t.now.Add(joinWithin)) +
			", every kubeconfig fetched before, and every join command and MachinePool that pins it: if its key leaked, replace them, see " + afterClusterCA
	}
	return status
}

// clusterCut says when whoever trusts only an older CA is refused.
// That is at the end of the grace, or before it, where a certificate that nobody can renew ends.
func (t *tenant) clusterCut(left record) string {
	at := left.graceEnd()
	for _, l := range t.clusterLeaves() {
		switch leaf := t.ownCertificate(l.secret); {
		case leaf != nil && !signedBy(leaf, left.own.Cert):
			at = earlier(at, leavesBefore(leaf))
		case l.secret == lodiav1alpha1.APIServerServingSecret:
			return "they are cut off already, since " + t.secret(l.secret) + " was lost or ended, too"
		}
	}
	return "on " + rfc3339(at) + " they are cut off"
}

// clusterBehind says what may keep the tenant from the bundle: cluster-info, which Tenant writes, or kube-root-ca.crt, which the controller manager does.
func (t *tenant) clusterBehind() string {
	bundle, manager := t.existing[t.secret(lodiav1alpha1.CABundleSecret)], t.components().ControllerManager
	if meta.IsStatusConditionTrue(t.cp.Status.Conditions, lodiav1alpha1.ConditionControllerManagerHeld) {
		return "; its kube-root-ca.crt waits for the controller manager, which is held: ControllerManagerHeld of ControlPlane " + t.cp.Name + " says why"
	}
	if restartedFor(manager, bundle) && !t.seen.RolledOut.IsZero() {
		due := t.seen.RolledOut.Add(rootCAWithin)
		if t.wakeAt(due); !t.now.Before(due) {
			return "; if kube-root-ca.crt in the tenant's kube-system holds another bundle, delete the pods of Deployment " + t.cp.Name + "-" + lodiav1alpha1.ControllerManagerComponent + ", which have read an older copy of the Secret"
		}
	}
	return "; if that takes long, the conditions of ControlPlane " + t.cp.Name + " say why"
}

func (t *tenant) clusterCost() string {
	const whom = "every node and every kubeconfig"
	name := t.secret(lodiav1alpha1.APIServerServingSecret)
	switch leaf := t.ownCertificate(lodiav1alpha1.APIServerServingSecret); {
	case !t.seen.HadEtcd:
		return ""
	case leaf == nil || !t.now.Before(leavesBefore(leaf)):
		return " and cuts " + whom + " off at once, since " + name + " is lost or has ended, too"
	case len(t.clusterTold()) == 0:
		return " and cuts " + whom + " off at once, since " + t.secret(lodiav1alpha1.CABundleSecret) + " and the components' kubeconfigs are lost, too"
	}
	return " and cuts " + whom + " off that is not replaced within 30 days"
}

func (t *tenant) clusterNote() string {
	left := t.clusterRecord()
	switch waits := len(left.replaced) > 0 && !left.clusterSigns(t.clusterTold(), t.now); {
	case waits && left.since.IsZero():
		return "; the key of the old cluster CA is lost, and every node and every kubeconfig has to be replaced within a grace that has not begun, see " + lostClusterCA
	case waits:
		return "; the key of the old cluster CA is lost: replace every node that joined before " + rfc3339(left.since) + ", and every kubeconfig fetched before it, " + t.clusterCut(left) + ", see " + lostClusterCA
	case t.clusterQueue.unattended(left):
		return "; a rotation of the cluster CA that no CredentialRotation drives runs to its end"
	}
	return ""
}
