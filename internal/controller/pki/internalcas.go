// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

// internalCA is a CA that nobody trusts but what Lodia runs, so that its rotation waits for no owner
// (docs/decisions/a-new-ca-signs-at-once.md).
type internalCA struct {
	name string
	// bundle has the roots, and pair is the certificate that is shown to those who trust them.
	bundle, pair lodiav1alpha1.Secret
	profile      certs.Profile
	lifetime     time.Duration
	// reread says that the API servers read bundle again while they run, so that they restart only for a CA that leaves it.
	reread bool
	// taken says whether everybody who is shown pair trusts the CA that the bundle has got.
	taken func(*Part, *tenant) bool
	// gone is when nobody shows a certificate of a CA before that of the record any more, and zero while somebody does.
	gone func(*Part, *tenant, record) time.Time
	// told are the CAs that its parties trust, where bundle is not what tells them, and waits says that a pair which is lost stays so for now.
	told  func(*tenant) set
	waits func(*tenant) bool
	// lag is what a rotation still waits for beside the API servers' restart, and empty where that is all.
	lag func(*tenant, record) string
}

// internalCAs are in the order in which they mostly hold up the end of a rotation of all of them.
func (r *Part) internalCAs(t *tenant) []internalCA {
	cas := []internalCA{{
		name: etcdCA, bundle: lodiav1alpha1.EtcdCASecret, pair: lodiav1alpha1.APIServerEtcdClientSecret,
		profile: certs.Profile{CommonName: "kube-apiserver-etcd-client", Usages: clientAuth}, lifetime: r.LeafLifetime,
		taken: (*Part).etcdTaken, gone: (*Part).etcdGone, told: (*tenant).etcdTold, waits: (*tenant).etcdPairWaits, lag: (*tenant).etcdLag,
	}}
	if t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		cas = append(cas, internalCA{
			name: tunnelCA, bundle: lodiav1alpha1.TunnelCASecret, pair: lodiav1alpha1.TunnelClientSecret,
			profile: certs.Profile{CommonName: "tunnel-client", Usages: clientAuth}, lifetime: certs.TunnelClientLifetime, reread: true,
			taken: (*Part).tunnelTaken, gone: (*Part).tunnelGone, lag: (*tenant).tunnelLag,
		})
	}
	return append(cas, internalCA{
		name: frontProxyCA, bundle: lodiav1alpha1.FrontProxyCASecret, pair: lodiav1alpha1.FrontProxyClientSecret,
		profile: certs.Profile{CommonName: contract.FrontProxyClientCommonName, Usages: clientAuth}, lifetime: r.LeafLifetime,
		taken: (*Part).frontProxyTaken, gone: (*Part).frontProxyGone, lag: (*tenant).frontProxyLag,
	})
}

// frontProxyTaken goes by the tenant's own copy, from which its extension API servers learn whom to trust.
func (r *Part) frontProxyTaken(t *tenant) bool {
	return t.tenantFollows(t.existing[t.secret(lodiav1alpha1.FrontProxyCASecret)])
}

// frontProxyGone is at once, since the tenant's copy drops a CA only once every API server has restarted, and had time to read the new pair
// (docs/decisions/trust-ends-with-a-restart.md).
func (r *Part) frontProxyGone(t *tenant, rec record) time.Time {
	if leaf := t.ownCertificate(lodiav1alpha1.FrontProxyClientSecret); leaf == nil || !signedBy(leaf, rec.own.Cert) {
		return time.Time{}
	}
	return t.now
}

func (r *Part) tunnelTaken(t *tenant) bool {
	at := takenAt(t.existing[t.secret(lodiav1alpha1.TunnelCASecret)], r.SignerPropagation)
	t.wakeAt(at)
	return come(at, t.now)
}

// tunnelGone goes by what Tenant has brought to the nodes, which until then show what a CA before signed.
func (r *Part) tunnelGone(t *tenant, rec record) time.Time {
	addons, pair := t.cp.Status.Addons, t.existing[t.secret(lodiav1alpha1.TunnelClientSecret)]
	leaf := t.ownCertificate(lodiav1alpha1.TunnelClientSecret)
	if leaf == nil || !signedBy(leaf, rec.own.Cert) || addons == nil || addons.TunnelClient.Hash != contract.TunnelClientHash(pair.Data) {
		return time.Time{}
	}
	return addons.TunnelClient.Since.Add(time.Second + r.SignerPropagation)
}

// internalFacts are what the pass has found beside the record of an internal CA.
type internalFacts struct {
	// first is Seen.NoEtcdYet.
	first bool
	// gone is the CA's.
	gone bool
}

// internalState is an internal CA with its record as that counts, lost where an old copy lies in its place, and with what its parties trust.
type internalState struct {
	internalCA
	rec  record
	told set
}

type internalStates []internalState

func (r *Part) internalStates(t *tenant) internalStates {
	var out internalStates
	for _, c := range r.internalCAs(t) {
		s := internalState{internalCA: c, rec: readRecord(t.existing[t.name("cakey-"+c.name)])}
		// Before the first Etcd there is nobody who trusts a CA.
		if !t.seen.NoEtcdYet {
			s.told = t.internalTold(c)
			s.rec = s.rec.counted(s.told, false)
		}
		out = append(out, s)
	}
	return out
}

// names is a record that names each object which one of the three does, for their one queue.
func (s internalStates) names() record {
	var out record
	for _, c := range s {
		out.uids = append(out.uids, c.rec.uids...)
	}
	return out
}

// served are the objects under way, which every record names in the end.
func (s internalStates) served(q *queue, cp *lodiav1alpha1.ControlPlane) []types.UID {
	var out []types.UID
	names := s.names()
	for i := range q.objects {
		if o := &q.objects[i]; !final(o, cp) && names.names(*o) {
			out = append(out, o.UID)
		}
	}
	return out
}

// left are the objects of a rotation under way that are all gone.
// It runs to its end with all three CAs, unless one is lost, which is replaced for an object alone.
func (s internalStates) left() []types.UID {
	i := slices.IndexFunc(s, func(c internalState) bool { return len(c.rec.replaced) > 0 })
	if _, lost := s.lost(); lost || i < 0 {
		return nil
	}
	return s[i].rec.uids
}

func (rec record) namesAll(uids []types.UID) bool {
	return !slices.ContainsFunc(uids, func(uid types.UID) bool { return !slices.Contains(rec.uids, uid) })
}

// lost is the first CA that is.
func (s internalStates) lost() (string, bool) {
	i := slices.IndexFunc(s, func(c internalState) bool { return c.rec.own == nil })
	if i < 0 {
		return "", false
	}
	return s[i].name, true
}

// busy says that one CA is still trusted beside another, or that a bundle is yet to say so.
func (s internalStates) busy() bool {
	return slices.ContainsFunc(s, func(c internalState) bool { return len(c.told) > 0 && !c.rec.starts(c.told) })
}

// wishes are what the objects ask of each record.
// A rotation under way is of every record, and the next one waits for the end of all three, unless one is lost.
func (s internalStates) wishes(q *queue, cp *lodiav1alpha1.ControlPlane) map[string]*wish {
	served, left, next, out := s.served(q, cp), s.left(), q.wish, map[string]*wish{}
	if _, lost := s.lost(); lost && !q.replace || !lost && s.busy() {
		next = nil
	}
	for _, c := range s {
		switch {
		case len(served) > 0:
			if !c.rec.namesAll(served) && (c.rec.own != nil || q.replace) {
				out[c.name] = &wish{uids: served}
			}
		case len(left) > 0 && !slices.ContainsFunc(left, func(uid types.UID) bool { return slices.Contains(c.rec.uids, uid) }):
			out[c.name] = &wish{uids: left}
		default:
			out[c.name] = next
		}
	}
	return out
}

func (rec record) internalStep(told set, w *wish, f internalFacts, issue func(there set) (*certs.Certificate, error)) (record, error) {
	if f.first {
		if w == nil {
			return rec, nil
		}
		return rec.alone(*w, told, issue)
	}
	rec = rec.counted(told, false)
	if w != nil && rec.starts(told) {
		return rec.begin(*w, told, issue)
	}
	if rec.own != nil && f.gone && told.same(rec.trusted()) {
		rec.authority = rec.drop()
	}
	return rec, nil
}

// restarts says whether what took a bundle with these roots has to start again for that of the record.
// A new CA with a link needs no restart, since who does not know it yet accepts what it signs.
func (rec record) restarts(before set, now time.Time) bool {
	kept := rec.trusted()
	return len(before) == 0 || !kept.only(before.has).same(before) || slices.ContainsFunc(kept, func(c *x509.Certificate) bool {
		return !before.has(c) && (!c.Equal(rec.own.Cert) || !rec.signs(before, false, now))
	})
}

func (t *tenant) internalTold(c internalCA) set {
	if c.told != nil {
		return c.told(t)
	}
	return roots(t.existing[t.secret(c.bundle)])
}

// internalCA takes the record of c a step on, before anything that is derived from it is written.
func (r *Part) internalCA(ctx context.Context, t *tenant, c internalCA, w *wish) error {
	rec, asked := t.asks(c.name, c.bundle, &queue{wish: w})
	facts := internalFacts{first: t.seen.NoEtcdYet}
	if rec.own != nil {
		gone := c.gone(r, t, rec)
		facts.gone = come(gone, t.now)
		if len(rec.replaced) > 0 {
			t.wakeAt(gone)
		}
	}
	rec, err := rec.internalStep(t.internalTold(c), asked, facts, r.newCA(t, c.name))
	if err != nil {
		return err
	}
	t.internal[c.name] = rec
	return r.applyRecord(ctx, t, c.name, rec)
}

func (r *Part) internalBundle(ctx context.Context, t *tenant, c internalCA) error {
	name, rec := t.secret(c.bundle), t.internal[c.name]
	stored := t.existing[name]
	pem, err := certs.Bundle(rec.trusted()...)
	if err != nil {
		return err
	}
	restarts := rec.restarts(roots(stored), t.now)
	if c.reread {
		restarts = t.reduces(stored, rec.trusted(), nil)
	}
	content, at := map[string][]byte{lodiav1alpha1.CACertKey: pem}, t.restartTime(stored, restarts)
	if c.name == etcdCA {
		content[contract.RestartTimeKey] = []byte(at[lodiav1alpha1.RestartTimeAnnotation])
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, content, nil, at, false)
	return nil
}

func (r *Part) internalPair(ctx context.Context, t *tenant, c internalCA) error {
	name, rec := t.secret(c.pair), t.internal[c.name]
	stored := t.existing[name]
	leaf, err := certs.Parse(data(stored, lodiav1alpha1.TLSCertKey), data(stored, lodiav1alpha1.TLSPrivateKeyKey))
	switch {
	case err == nil && t.current(leaf, rec.own, c.profile):
		t.wakeAt(certs.RenewalTime(leaf.Cert))
	case err == nil && certs.Matches(leaf.Cert, c.profile) && rec.stays(leaf, t.internalTold(c), c.taken(r, t), t.now):
		t.wakeAt(leaf.Cert.NotAfter)
	case c.waits != nil && c.waits(t):
		t.etcdPairAwaited = true
		return nil
	default:
		if leaf, err = rec.own.Issue(c.profile, t.now, c.lifetime); err != nil {
			return err
		}
		t.wakeAt(certs.RenewalTime(leaf.Cert))
	}
	content, err := tlsContent(leaf, leaf.Links...)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeTLS, content, nil, nil, false)
	return nil
}

func (r *Part) internalStands(t *tenant, s internalStates) standing {
	const what = "the internal CAs"
	left := s.names()
	return standing{
		left:  left,
		waits: func() rotationStatus { return r.internalWaits(t, s) },
		stalled: func(o *lodiav1alpha1.CredentialRotation) (string, string) {
			switch ca, lost := s.lost(); {
			case t.internalQueue.open, !lost && s.busy():
				return lodiav1alpha1.ReasonRotationInProgress, t.internalQueue.turn(left, what)
			case lost && !t.replaces(o):
				return lostSay(t.name("cakey-"+ca), internalCost)
			case t.writeErr == nil:
				return "", ""
			}
			return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
		},
	}
}

func (r *Part) internalWaits(t *tenant, s internalStates) rotationStatus {
	switch ca, lost := s.lost(); {
	case lost && t.internalQueue.replace:
		return rotationStatus{ready: waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay())}
	case lost:
		return rotationStatus{ready: waiting(lostSay(t.name("cakey-"+ca), internalCost))}
	}
	served := s.served(&t.internalQueue, t.cp)
	for _, c := range s {
		if message := r.internalLag(t, c, served); message != "" {
			return rotationStatus{ready: waiting(lodiav1alpha1.ReasonCompleting, message)}
		}
	}
	return rotationStatus{
		ready: metav1.Condition{
			Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted,
			Message: "nothing trusts the old internal CAs but an extension API server with a CA file of its own; what any extension API server has open from before lasts until it restarts, see " + internalCAsGuide,
		},
		completion: &metav1.Time{Time: t.now.UTC()},
	}
}

// internalLag is what the rotation of c for the objects served still waits for, and empty where it is over.
func (r *Part) internalLag(t *tenant, c internalState, served []types.UID) string {
	if !c.rec.namesAll(served) {
		return t.rotationEnd()
	}
	if gone := c.gone(r, t, c.rec); len(c.rec.replaced) > 0 && !gone.IsZero() {
		at := "next"
		if !come(gone, t.now) {
			at = "at " + rfc3339(gone)
		}
		return "the old " + c.name + " CA leaves " + t.secret(c.bundle) + " " + at
	}
	if lag := c.lag(t, c.rec); lag != "" {
		return lag
	}
	if !restartedFor(t.components().APIServer, t.existing[t.secret(c.bundle)]) {
		return t.rotationEnd()
	}
	return ""
}

func (t *tenant) frontProxyLag(rec record) string {
	bundle := lodiav1alpha1.FrontProxyCASecret
	switch {
	case len(rec.replaced) > 0:
		return "the old front-proxy CA leaves " + t.secret(bundle) + " once the ConfigMap extension-apiserver-authentication in the tenant has the new one" + t.says()
	case !t.tenantFollows(t.existing[t.secret(bundle)]):
		return t.rotationEnd()
	}
	return ""
}

func (t *tenant) tunnelLag(rec record) string {
	if len(rec.replaced) == 0 {
		return ""
	}
	return "the old tunnel CA leaves " + t.secret(lodiav1alpha1.TunnelCASecret) + " once the nodes have a certificate of the new one" + t.says()
}
