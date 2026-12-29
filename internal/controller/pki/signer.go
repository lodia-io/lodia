// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"bytes"
	"crypto/x509"
	"slices"
	"time"

	"go.lodia.io/lodia/internal/certs"
)

// signers is <cp>-kubelet-signer: current signs, next waits until every API server trusts it, and replaced are those before.
// A kubelet sends its own certificate alone, so no link helps here (docs/decisions/rotations-run-from-secrets.md).
type signers struct {
	current, next *certs.Certificate
	replaced      set
}

func (s signers) all() set {
	out := s.replaced
	for _, c := range []*certs.Certificate{s.current, s.next} {
		if c != nil {
			out = out.with(c.Cert)
		}
	}
	return out
}

// signedBy asks for no validity, so that an operator whose clock is behind knows what another has just signed.
func signedBy(c, ca *x509.Certificate) bool {
	return bytes.Equal(c.RawIssuer, ca.RawSubject) && c.CheckSignatureFrom(ca) == nil
}

// due leaves out a certificate that ends with its CA: a new one would end then, too.
func due(c, ca *x509.Certificate, now time.Time) bool {
	return !now.Before(certs.RenewalTime(c)) && c.NotAfter.Before(ca.NotAfter)
}

// step is what the Secret holds after a pass, by the client CA that ca records and by the signers told, which the bundle holds.
// taken says that every API server has that bundle.
func (s signers) step(ca record, told set, taken bool, now time.Time, issue func(there set) (*certs.Certificate, error)) (signers, error) {
	verified := func(c *x509.Certificate) bool {
		return slices.ContainsFunc(ca.trusted(), func(root *x509.Certificate) bool { return signedBy(c, root) })
	}
	replaced := s.replaced.with(told...)
	if c := s.current; c != nil && (!verified(c.Cert) || !now.Before(c.Cert.NotAfter)) {
		replaced, s.current = replaced.with(c.Cert), nil
	}
	if c := s.next; c != nil && !signedBy(c.Cert, ca.own.Cert) {
		// It has signed nothing.
		replaced, s.next = replaced.without(c.Cert), nil
	}
	switch c := s.current; {
	case c != nil && signedBy(c.Cert, ca.own.Cert) && !due(c.Cert, ca.own.Cert, now):
		s.next = nil
	case s.next == nil:
		next, err := issue(s.all().with(replaced...))
		if err != nil {
			return signers{}, err
		}
		s.next = next
	case taken && told.has(s.next.Cert):
		s.current, s.next = s.next, nil
	}
	s.replaced = nil
	inUse := s.all()
	replaced = replaced.only(func(c *x509.Certificate) bool { return !inUse.has(c) && now.Before(c.NotAfter) })
	s.replaced = replaced.only(verified)
	if ca.revoke {
		return s, nil
	}
	for _, c := range replaced {
		sameKey := func(o *x509.Certificate) bool {
			return bytes.Equal(o.RawSubjectPublicKeyInfo, c.RawSubjectPublicKeyInfo)
		}
		// One that the bundle has lost beside a younger one comes from an old copy.
		if slices.ContainsFunc(s.replaced, sameKey) || told.youngerThan(c) && !slices.ContainsFunc(told, sameKey) {
			continue
		}
		certified, err := ca.own.Certify(c, earlier(now.Add(certifiedFor), c.NotAfter))
		if err != nil {
			return signers{}, err
		}
		s.replaced = s.replaced.with(certified)
	}
	return s, nil
}
