// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"maps"
	"net"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

// etcdGeneration is one generation of the certificates of etcd's members, which a member reads whole when it starts.
type etcdGeneration struct {
	number int
	roots  set
	// leaves are in the order of etcdProfiles, without those that cannot be read.
	leaves []*certs.Certificate
	// full says that its roots and each leaf can be read.
	full bool
	// whole says that no Secret of it is lost or on its way out.
	whole bool
}

func (g etcdGeneration) of(ca *x509.Certificate) bool {
	return len(g.leaves) > 0 && !slices.ContainsFunc(g.leaves, func(l *certs.Certificate) bool { return !signedBy(l.Cert, ca) })
}

// ends is when the first of its certificates does.
func (g etcdGeneration) ends() time.Time {
	var at time.Time
	for _, l := range g.leaves {
		if at.IsZero() || l.Cert.NotAfter.Before(at) {
			at = l.Cert.NotAfter
		}
	}
	return at
}

// accepts says whether who runs g takes the certificates of who runs o.
func (g etcdGeneration) accepts(o etcdGeneration, now time.Time) bool {
	return !slices.ContainsFunc(o.leaves, func(l *certs.Certificate) bool {
		return !slices.ContainsFunc(g.roots, func(root *x509.Certificate) bool { return certs.Verify(l.Cert, root, now, l.Links...) == nil })
	})
}

// etcdFacts are what the pass has found beside the record of etcd's CA.
type etcdFacts struct {
	members contract.EtcdMembers
	// known are the generations that a member can have started with and whose roots can be read, the newest first, those that are being deleted among them.
	// newest is the first of them that is full, and empty where there is none.
	known  []etcdGeneration
	newest etcdGeneration
	// bundle is what an API server that starts trusts, and restarted says that every one has started since it was written.
	bundle    set
	restarted bool
}

// told are the CAs that the members trust, but for one that the bundle lacks: that has left, and the members follow.
// Where the generations or the bundle are lost, the other tells alone.
func (f etcdFacts) told() set {
	switch {
	case len(f.known) == 0:
		return f.bundle
	case len(f.bundle) == 0:
		return f.known[0].roots
	}
	return f.known[0].roots.only(f.bundle.has)
}

// run says whether every member runs the newest generation.
func (f etcdFacts) run() bool { return f.members.Run(f.newest.number) }

// shown says that every member shows a certificate of ca.
func (f etcdFacts) shown(ca *x509.Certificate) bool { return f.run() && f.newest.of(ca) }

func (g etcdGeneration) stays(rec record, told set, taken bool, now time.Time) bool {
	return len(g.leaves) > 0 && !slices.ContainsFunc(g.leaves, func(l *certs.Certificate) bool { return !rec.stays(l, told, taken, now) })
}

// etcdStays says whether the members go on with certificates of an old CA, since some of them, or an API server, would refuse the new one's.
func (rec record) etcdStays(f etcdFacts, now time.Time) bool {
	return f.newest.stays(rec, f.bundle, f.run() && f.newest.roots.has(rec.own.Cert) && f.restarted, now)
}

// etcdPairWaits says whether the new CA may not sign the API servers' pair yet, however much they need one.
// Members that go on with a good certificate of an old CA would refuse it.
func (rec record) etcdPairWaits(f etcdFacts, now time.Time) bool {
	return f.newest.stays(rec, f.newest.roots, f.run(), now)
}

// etcdRolls says whether another generation comes now.
// keeps says that the certificates of the newest one go on, and startable that a member can start with the one that the Etcd names.
// It can, too, once the Etcd names the newest one.
func (rec record) etcdRolls(f etcdFacts, keeps, startable bool, now time.Time) bool {
	fits := keeps && f.newest.whole && f.newest.number >= f.members.Generation && f.newest.roots.same(rec.trusted())
	startable = startable || f.newest.whole && f.newest.number > f.members.Generation
	return !fits && (!startable || f.members.MayRoll(f.newest.number, f.newest.ends(), now))
}

// awaits says what the next certificates wait for where MayRoll lets none come.
func (f etcdFacts) awaits() string {
	until := "a snapshot reaches the bucket, see BackupReady"
	if !f.run() {
		until = "every member is ready, see DatastoreReady"
	}
	return "etcd's next certificates wait until " + until + "; the present ones end " + rfc3339(f.newest.ends())
}

// etcdLeaves says whether an old CA leaves once every API server shows pair: the members show certificates of the new one, too.
// The members trust the old one until the generation without it, so it stays as long as that may not come.
func (rec record) etcdLeaves(f etcdFacts, pair *x509.Certificate, now time.Time) bool {
	return pair != nil && signedBy(pair, rec.own.Cert) && f.shown(rec.own.Cert) && f.members.MayRoll(f.newest.number, f.newest.ends(), now)
}

// etcdApart says whether a member that has restarted for the newest generation and one that has yet to refuse each other, so that the roll cannot end by itself.
// Of generations that are lost nobody can tell: members refuse a new CA without a link that they have not been told of, but none refuses the oldest.
func (rec record) etcdApart(f etcdFacts, now time.Time) bool {
	switch {
	case f.run() || f.newest.number == 0:
		return false
	case len(f.known) == 1 && rec.signs(nil, false, now):
		return false
	case len(f.known) == 1:
		oldest := slices.MinFunc(rec.replaced, func(a, b *x509.Certificate) int { return a.NotBefore.Compare(b.NotBefore) })
		return !etcdGeneration{roots: set{oldest}}.accepts(f.newest, now)
	}
	return slices.ContainsFunc(f.known, func(g etcdGeneration) bool {
		return g.number != f.newest.number && (!g.accepts(f.newest, now) || !f.newest.accepts(g, now))
	})
}

func (t *tenant) readEtcd(g int) etcdGeneration {
	out := etcdGeneration{number: g, roots: roots(t.existing[t.etcdName(contract.EtcdCARole, g)]), whole: t.etcdComplete(g)}
	for _, p := range t.etcdProfiles() {
		s := t.existing[t.etcdName(p.role, g)]
		if leaf, err := certs.Parse(data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey)); err == nil {
			out.leaves = append(out.leaves, leaf)
		}
	}
	out.full = len(out.roots) > 0 && len(out.leaves) == len(t.etcdProfiles())
	return out
}

func (t *tenant) etcdFacts() etcdFacts {
	bundle := t.existing[t.secret(lodiav1alpha1.EtcdCASecret)]
	f := etcdFacts{members: t.seen.Etcd, bundle: roots(bundle), restarted: restartedFor(t.components().APIServer, bundle)}
	for _, g := range slices.Backward(slices.Sorted(maps.Keys(t.generations))) {
		f.know(t.readEtcd(g))
	}
	return f
}

// know takes a generation that is there, each after the newer ones.
func (f *etcdFacts) know(g etcdGeneration) {
	// The Etcd takes none that lacks a Secret, so above the one that it names nobody has started with such a one.
	if len(g.roots) == 0 || !g.full && g.number > f.members.Generation {
		return
	}
	f.known = append(f.known, g)
	if f.newest.number == 0 && g.full {
		f.newest = g
	}
}

func (t *tenant) etcdTold() set { return t.etcdFacts().told() }

func (t *tenant) etcdPairWaits() bool { return t.internal[etcdCA].etcdPairWaits(t.etcdFacts(), t.now) }

func (r *Part) etcdTaken(t *tenant) bool { return t.etcdFacts().run() }

func (r *Part) etcdGone(t *tenant, rec record) time.Time {
	const pair = lodiav1alpha1.APIServerEtcdClientSecret
	if !rec.etcdLeaves(t.etcdFacts(), t.ownCertificate(pair), t.now) {
		return time.Time{}
	}
	return settled(t.existing[t.secret(pair)], r.SignerPropagation)
}

func (t *tenant) etcdLag(rec record) string {
	if f := t.etcdFacts(); len(rec.replaced) == 0 && f.run() && f.newest.roots.same(rec.trusted()) {
		return ""
	}
	return "etcd's members and the API servers restart until they use the new etcd CA alone" + t.says()
}

// etcd writes a generation where the record asks for another, and deletes those that no member runs any more.
func (r *Part) etcd(ctx context.Context, t *tenant) error {
	rec, f, profiles := t.internal[etcdCA], t.etcdFacts(), t.etcdProfiles()
	current, fits := len(f.newest.leaves) > 0, true
	for i, leaf := range f.newest.leaves {
		current = current && t.current(leaf, rec.own, profiles[i].profile)
		fits = fits && certs.Matches(leaf.Cert, profiles[i].profile)
	}
	keeps := current || fits && rec.etcdStays(f, t.now)
	next := etcdGeneration{number: f.newest.number, leaves: f.newest.leaves}
	// A Secret that is being deleted still counts, since the etcd's engine holds it while the etcd names it (docs/decisions/etcd-druid-assumptions.md).
	startable := !slices.ContainsFunc(contract.EtcdCertificateRoles(), func(role contract.EtcdCertificateRole) bool {
		return t.existing[t.etcdName(role, f.members.Generation)] == nil
	})
	rolls := rec.etcdRolls(f, keeps, startable, t.now)
	if !rolls && !keeps {
		t.etcdAwaits = f.awaits()
	}
	if rolls {
		if !keeps {
			next.leaves = nil
			for _, p := range profiles {
				leaf, err := rec.own.Issue(p.profile, t.now, r.LeafLifetime)
				if err != nil {
					return err
				}
				next.leaves = append(next.leaves, leaf)
			}
		}
		// Above every one present, so that it takes no name of a leftover.
		next.number = 1 + slices.Max(append(slices.Collect(maps.Keys(t.generations)), f.members.Generation))
		next.roots = rec.trusted()
		if err := r.writeEtcd(ctx, t, next); err != nil {
			return err
		}
	}
	for _, leaf := range next.leaves {
		if signedBy(leaf.Cert, rec.own.Cert) {
			t.wakeAt(certs.RenewalTime(leaf.Cert))
		}
	}
	for _, g := range slices.Backward(slices.Sorted(maps.Keys(t.generations))) {
		if g == next.number || g == f.members.Generation || !f.run() {
			r.adopt(ctx, t, g)
			// From then on the next one waits for no member, and whoever still shows these is refused.
			t.wakeAt(t.readEtcd(g).ends().Add(time.Second))
			continue
		}
		for _, role := range contract.EtcdCertificateRoles() {
			r.remove(ctx, t, t.existing[t.etcdName(role, g)])
		}
	}
	return nil
}

// adopt gives a generation that stays its label and its owner back.
// Without the owner it would outlive the ControlPlane with its keys, and without the label the operator's cache would not show it.
func (r *Part) adopt(ctx context.Context, t *tenant, g int) {
	for _, role := range contract.EtcdCertificateRoles() {
		if s := t.existing[t.etcdName(role, g)]; s != nil && s.DeletionTimestamp == nil {
			r.applySecret(ctx, t, s.Name, s.Type, s.Data, nil, nil, true)
		}
	}
}

// writeEtcd writes a generation whole and immutable: etcd-druid restarts no member for new content under an old name.
func (r *Part) writeEtcd(ctx context.Context, t *tenant, g etcdGeneration) error {
	pem, err := certs.Bundle(g.roots...)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, t.etcdName(contract.EtcdCARole, g.number), corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: pem}, nil, nil, true)
	for i, p := range t.etcdProfiles() {
		content, err := tlsContent(g.leaves[i], g.leaves[i].Links...)
		if err != nil {
			return err
		}
		r.applySecret(ctx, t, t.etcdName(p.role, g.number), corev1.SecretTypeTLS, content, nil, nil, true)
	}
	t.generations[g.number] = true
	if t.writeErr == nil {
		logf.FromContext(ctx).Info("wrote a new generation of etcd's certificates", "generation", g.number, "expires", g.ends().UTC().Format(time.RFC3339))
	}
	return nil
}

func (t *tenant) etcdComplete(g int) bool {
	for _, role := range contract.EtcdCertificateRoles() {
		if s := t.existing[t.etcdName(role, g)]; s == nil || s.DeletionTimestamp != nil {
			return false
		}
	}
	return true
}

func (t *tenant) etcdName(role contract.EtcdCertificateRole, generation int) string {
	return contract.EtcdCertificateSecretName(t.cp.Name, role, generation)
}

type etcdProfile struct {
	role    contract.EtcdCertificateRole
	profile certs.Profile
}

// etcdProfiles are the certificates that etcd-druid expects (docs/decisions/etcd-druid-assumptions.md).
func (t *tenant) etcdProfiles() []etcdProfile {
	n := contract.EtcdName(t.cp.Name)
	forms := func(names ...string) []string {
		var out []string
		for _, s := range names {
			out = append(out, s, s+"."+t.cp.Namespace, s+"."+t.cp.Namespace+".svc", s+"."+t.cp.Namespace+".svc.cluster.local")
		}
		return out
	}
	local := []string{n + "-local"}
	loopback := []net.IP{net.ParseIP("127.0.0.1")}
	return []etcdProfile{
		{contract.EtcdServerRole, certs.Profile{CommonName: n, Usages: serverClientAuth, DNSNames: slices.Concat(local, forms(n+"-client", "*."+n+"-peer"), []string{"localhost"}), IPAddresses: loopback}},
		{contract.EtcdPeerRole, certs.Profile{CommonName: n + "-peer", Usages: serverClientAuth, DNSNames: forms(n+"-peer", "*."+n+"-peer")}},
		{contract.EtcdBackupRestoreRole, certs.Profile{CommonName: n + "-backup-restore", Usages: serverAuth, DNSNames: slices.Concat(local, forms(n+"-client", "*."+n+"-peer"), []string{"localhost"}), IPAddresses: loopback}},
		{contract.EtcdClientRole, certs.Profile{CommonName: n + "-client", Usages: clientAuth}},
	}
}
