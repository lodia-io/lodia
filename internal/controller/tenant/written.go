// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"go.lodia.io/lodia/internal/tenantclient"
)

// record is what the passes over one tenant remember, by the id of each object.
// It holds only what Lodia has sent, and never what the tenant lists.
type record struct {
	// left has a digest of what the last apply that landed sent, and of what it left.
	left map[entry][sha256.Size]byte
	// unwritten are the objects whose last apply was refused or failed, that of the latest last.
	unwritten []entry
}

// apply sends an object only where the tenant does not have it as its last apply left it
// (docs/decisions/a-pass-starts-from-the-cache.md).
func (a tenantAPI) apply(ctx context.Context, e entry, body []byte) error {
	// One that the end of the pass kept from being sent keeps its turn.
	if err := ctx.Err(); err != nil {
		return failed(e, err)
	}
	err := a.write(ctx, e, body)
	if a.dry {
		return err
	}
	a.kept.unwritten = slices.DeleteFunc(a.kept.unwritten, func(id entry) bool { return id == e.id() })
	if err != nil {
		a.kept.unwritten = append(a.kept.unwritten, e.id())
	}
	return err
}

func (a tenantAPI) write(ctx context.Context, e entry, body []byte) error {
	existing, err := a.look(ctx, e)
	if err != nil {
		return err
	}
	if existing != nil && a.kept.left[e.id()] == digest(body, existing) {
		return nil
	}
	answer, err := a.send(ctx, e, body)
	if err != nil {
		return failed(e, err)
	}
	if a.dry {
		return nil
	}
	left, err := tenantclient.Decode(answer, nil, objectOf(e.Kind))
	if err != nil {
		return failed(e, err)
	}
	a.seen[e.id()], a.kept.left[e.id()] = left, digest(body, left)
	return nil
}

// digest changes with every change of what Lodia applied: an entry of managedFields loses a field once another has changed its value.
// The generation tells of a field that nobody had set, and the entry's time of other values under the same fields, where a kind has no generation.
func digest(body []byte, left *object) [sha256.Size]byte {
	return sha256.Sum256(fmt.Appendf(nil, "%x %s %d %x", sha256.Sum256(body), left.uid, left.generation, left.entries))
}

// inTurn puts what the last pass did not get written at the end, so that a webhook that hangs holds up nothing else of the tenant.
// A workload stays behind the file that its pods read as they start.
func (r *record) inTurn(objects []*unstructured.Unstructured) {
	turn := func(obj *unstructured.Unstructured) int {
		id := entryOf(obj).id()
		return max(slices.Index(r.unwritten, id), slices.Index(r.unwritten, readAtStart[id]))
	}
	slices.SortStableFunc(objects, func(a, b *unstructured.Unstructured) int { return cmp.Compare(turn(a), turn(b)) })
}
