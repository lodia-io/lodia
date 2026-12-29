// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"slices"
	"time"

	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

const (
	// clusterGrace is absentGrace where the key of the cluster CA is lost: it can be lowered later, and never raised.
	clusterGrace int64 = 30 * 24 * 60 * 60
	// joinWithin is how long after its look at cluster-info a node may still be joining.
	joinWithin = 15 * time.Minute
)

type clusterFacts struct {
	// first says that the ControlPlane has had no Etcd yet, so that no node and no kubeconfig trusts a CA of it.
	first bool
	// written says that the kubeconfigs of the components hold what the bundle holds, and taken that the tenant does.
	written, taken bool
	// shown says that every server of the control plane shows a certificate of the CA.
	shown bool
}

func (rec record) clusterStep(told set, w *wish, f clusterFacts, now time.Time, issue func(there set) (*certs.Certificate, error)) (record, error) {
	if f.first {
		if w == nil || rec.own == nil && !w.anew {
			return rec, nil
		}
		next, err := issue(rec.trusted().with(told...))
		return record{authority: authority{own: next}, uids: w.uids}, err
	}
	behind := len(rec.replaced) > 0 && len(told) > 0 && !told.has(rec.own.Cert)
	rec = rec.beside(told)
	if w != nil && (rec.own != nil || w.anew) && rec.starts(told) {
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
