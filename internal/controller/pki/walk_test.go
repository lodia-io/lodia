// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"hash/maphash"
	"slices"
	"strings"
	"testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func rotatableOf(name lodiav1alpha1.RotationCredential) rotatable {
	return rotatables[slices.IndexFunc(rotatables, func(c rotatable) bool { return c.name == name })]
}

type walkStep[S comparable] struct {
	what string
	to   S
}

type walkSpace[S comparable] struct {
	steps, events func(S) []walkStep[S]
	broken        func(S) string
	rest          func(S) string
	cut           func(S) bool
}

func walk[S comparable](t *testing.T, begin S, of walkSpace[S]) {
	t.Helper()
	seed := maphash.MakeSeed()
	ids, states, parents, sameHash := map[uint64]int32{maphash.Comparable(seed, begin): 0}, []S{begin}, []int32{-1}, []int32{-1}
	var steps []int32
	until := []int32{0}
	var rests []bool
	fail := func(i int32, why string) {
		t.Helper()
		t.Fail()
		var path []string
		for ; parents[i] >= 0; i = parents[i] {
			before := states[parents[i]]
			all := slices.Concat(of.steps(before), of.events(before))
			path = append(path, "  "+all[slices.IndexFunc(all, func(s walkStep[S]) bool { return s.to == states[i] })].what)
		}
		slices.Reverse(path)
		t.Fatalf("%s, in %d states:\n%s", why, len(states), strings.Join(path, "\n"))
	}
	for i := int32(0); int(i) < len(states); i++ {
		s := states[i]
		if why := of.broken(s); why != "" {
			fail(i, why)
		}
		if of.cut(s) {
			until, rests = append(until, int32(len(steps))), append(rests, true)
			continue
		}
		own := of.steps(s)
		if len(own) == 0 {
			if why := of.rest(s); why != "" {
				fail(i, why)
			}
		}
		rests = append(rests, len(own) == 0)
		for k, step := range slices.Concat(own, of.events(s)) {
			hash := maphash.Comparable(seed, step.to)
			first, ok := ids[hash]
			if !ok {
				first = -1
			}
			id := first
			for id >= 0 && states[id] != step.to {
				id = sameHash[id]
			}
			if id < 0 {
				id = int32(len(states))
				ids[hash] = id
				states, parents, sameHash = append(states, step.to), append(parents, i), append(sameHash, first)
			}
			if k < len(own) {
				steps = append(steps, id)
			}
		}
		until = append(until, int32(len(steps)))
	}
	for changed := true; changed; {
		changed = false
		for i := len(states) - 1; i >= 0; i-- {
			if !rests[i] && slices.ContainsFunc(steps[until[i]:until[i+1]], func(next int32) bool { return rests[next] }) {
				rests[i], changed = true, true
			}
		}
	}
	if i := slices.Index(rests, false); i >= 0 {
		fail(int32(i), "never at rest")
	}
	t.Logf("held in %d states", len(states))
}
