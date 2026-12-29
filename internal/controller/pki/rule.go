// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"slices"
	"time"

	"go.lodia.io/lodia/internal/certs"
)

// maxLinks is how many rotations a party can sleep through and still accept what the newest CA signs.
const maxLinks = 4

// set is certificates of CAs, in no order and none of them twice.
type set []*x509.Certificate

func (s set) has(c *x509.Certificate) bool {
	return slices.ContainsFunc(s, c.Equal)
}

func (s set) with(more ...*x509.Certificate) set {
	out := slices.Clone(s)
	for _, c := range more {
		if !out.has(c) {
			out = append(out, c)
		}
	}
	return out
}

func (s set) only(keep func(*x509.Certificate) bool) set {
	return slices.DeleteFunc(slices.Clone(s), func(c *x509.Certificate) bool { return !keep(c) })
}

func (s set) without(c *x509.Certificate) set {
	return s.only(func(o *x509.Certificate) bool { return !o.Equal(c) })
}

func (s set) same(o set) bool {
	return len(s) == len(o) && !slices.ContainsFunc(s, func(c *x509.Certificate) bool { return !o.has(c) })
}

// youngerThan says whether s holds a certificate younger than c.
// Lodia makes each one younger than what is there, so its NotBefore tells the order, whatever the clocks of two operators say.
func (s set) youngerThan(c *x509.Certificate) bool {
	return slices.ContainsFunc(s, func(o *x509.Certificate) bool { return o.NotBefore.After(c.NotBefore) })
}

// authority is a CA of a tenant with its links, nil where it is lost, and those before it that are still trusted.
// Its five functions are the rule by which every CA is rotated (docs/decisions/rotations-run-from-secrets.md).
// told are the CAs that the others are told to trust now.
type authority struct {
	own      *certs.Certificate
	replaced set
}

func (a authority) trusted() set {
	if a.own == nil {
		return a.replaced
	}
	return a.replaced.with(a.own.Cert)
}

// against reads the CA beside what is told, and the other four functions work on its answer.
// gone says that nobody shows a certificate of an older CA any more.
func (a authority) against(told set, gone bool) authority {
	switch {
	case a.own == nil || len(told) == 0:
		return a
	case told.has(a.own.Cert) && gone:
		a.replaced = a.replaced.only(told.has)
		return a
	case told.has(a.own.Cert):
		a.replaced = told.without(a.own.Cert)
		return a
	case !told.youngerThan(a.own.Cert):
		// The others are behind.
		a.replaced = a.replaced.with(told...)
		return a
	}
	// An old copy counts as lost.
	return authority{}
}

// starts says whether the first write of a rotation may come.
func (a authority) starts(told set) bool {
	return a.own == nil || len(a.replaced) == 0 && told.same(set{a.own.Cert})
}

// rotate is the first write: next takes the place of the CA, which certifies it unless it is lost.
// next has to be younger than every CA in the record and in told.
func (a authority) rotate(next *certs.Certificate, told set) (authority, error) {
	out := authority{own: &certs.Certificate{Cert: next.Cert, Key: next.Key}, replaced: a.trusted().with(told...)}
	if a.own == nil {
		return out, nil
	}
	link, err := a.own.Certify(next.Cert, next.Cert.NotAfter)
	if err != nil {
		return authority{}, err
	}
	links := append([]*x509.Certificate{link}, a.own.Links...)
	out.own.Links = links[:min(len(links), maxLinks)]
	return out, nil
}

// signs says whether what the CA signs is accepted by everybody.
// It is where there was no CA before it, where its links lead to one that was, and once all have taken the bundle that holds it.
func (a authority) signs(told set, taken bool, now time.Time) bool {
	return len(a.replaced) == 0 || taken && told.has(a.own.Cert) || slices.ContainsFunc(a.replaced, func(root *x509.Certificate) bool {
		return len(a.own.Links) > 0 && certs.Verify(a.own.Links[0], root, now, a.own.Links[1:]...) == nil
	})
}

// drop is the last write. The links stay, for whoever has not heard of the rotation.
func (a authority) drop() authority {
	a.replaced = nil
	return a
}
