// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"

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
}

func (r *Part) internalCAs(t *tenant) []internalCA {
	cas := []internalCA{
		{
			name: frontProxyCA, bundle: lodiav1alpha1.FrontProxyCASecret, pair: lodiav1alpha1.FrontProxyClientSecret,
			profile: certs.Profile{CommonName: contract.FrontProxyClientCommonName, Usages: clientAuth}, lifetime: r.LeafLifetime,
			taken: (*Part).frontProxyTaken, gone: (*Part).frontProxyGone,
		},
		{
			name: etcdCA, bundle: lodiav1alpha1.EtcdCASecret, pair: lodiav1alpha1.APIServerEtcdClientSecret,
			profile: certs.Profile{CommonName: "kube-apiserver-etcd-client", Usages: clientAuth}, lifetime: r.LeafLifetime,
			taken: (*Part).etcdTaken, gone: (*Part).etcdGone, told: (*tenant).etcdTold, waits: (*tenant).etcdPairWaits,
		},
	}
	if t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		cas = append(cas, internalCA{
			name: tunnelCA, bundle: lodiav1alpha1.TunnelCASecret, pair: lodiav1alpha1.TunnelClientSecret,
			profile: certs.Profile{CommonName: "tunnel-client", Usages: clientAuth}, lifetime: certs.TunnelClientLifetime, reread: true,
			taken: (*Part).tunnelTaken, gone: (*Part).tunnelGone,
		})
	}
	return cas
}

// frontProxyTaken goes by the tenant's own copy, from which its extension API servers learn whom to trust.
func (r *Part) frontProxyTaken(t *tenant) bool {
	return t.tenantFollows(t.existing[t.secret(lodiav1alpha1.FrontProxyCASecret)])
}

func (r *Part) frontProxyGone(t *tenant, rec record) time.Time {
	return r.pairGone(t, rec, lodiav1alpha1.FrontProxyClientSecret)
}

// pairGone is at once where the CA has a link, since then nobody is refused who shows the pair before.
func (r *Part) pairGone(t *tenant, rec record, pair lodiav1alpha1.Secret) time.Time {
	switch leaf := t.ownCertificate(pair); {
	case leaf == nil || !signedBy(leaf, rec.own.Cert):
		return time.Time{}
	case rec.signs(nil, false, t.now):
		return t.now
	}
	return settled(t.existing[t.secret(pair)], r.SignerPropagation)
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
func (r *Part) internalCA(ctx context.Context, t *tenant, c internalCA) error {
	rec, asked := t.asks(c.name, c.bundle, &queue{})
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
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: pem}, nil, t.restartTime(stored, restarts), false)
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
