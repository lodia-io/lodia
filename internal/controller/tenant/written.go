// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"cmp"
	"context"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"go.lodia.io/lodia/internal/tenantclient"
)

// record is what the passes over one tenant remember.
type record struct {
	// unwritten has the ids of the objects whose last apply was refused or failed, that of the latest last.
	unwritten []entry
}

// apply sends an object only where the tenant does not have it as it is rendered.
// Without hasFile the tenant has not got the ConfigMap that the object's pods read as they start (readAtStart).
// A workload that exists is left as it is then: it would roll on the old file, and nothing would roll it once the new one is there.
// One that is missing is made without the hash, which the apply after the file's brings.
func (a tenantAPI) apply(ctx context.Context, obj *unstructured.Unstructured, hasFile bool) error {
	e := entryOf(obj)
	// One that the end of the pass kept from being sent keeps its turn.
	if err := ctx.Err(); err != nil {
		return failed(e, err)
	}
	err := a.write(ctx, e, obj, hasFile)
	if a.dry {
		return err
	}
	a.kept.unwritten = slices.DeleteFunc(a.kept.unwritten, func(id entry) bool { return id == e.id() })
	if err != nil {
		a.kept.unwritten = append(a.kept.unwritten, e.id())
	}
	return err
}

func (a tenantAPI) write(ctx context.Context, e entry, obj *unstructured.Unstructured, hasFile bool) error {
	existing, err := a.look(ctx, e, obj.Object)
	if err != nil {
		return err
	}
	if existing != nil && (existing.stands || !hasFile) {
		return nil
	}
	sent := obj
	if !hasFile {
		sent = withoutHash(obj)
	}
	body, err := sent.MarshalJSON()
	if err != nil {
		return failed(e, err)
	}
	answer, err := a.send(ctx, e, body)
	if err != nil {
		return failed(e, err)
	}
	if a.dry {
		return nil
	}
	left, err := tenantclient.Decode(answer, nil, objectOf(e.Kind, obj.Object))
	if err != nil {
		return failed(e, err)
	}
	a.seen[e.id()] = left
	return nil
}

// inTurn puts what the last pass did not get written at the end, so that a webhook that hangs on it holds up no other object.
// A workload stays behind the file that its pods read as they start.
func (r *record) inTurn(objects []*unstructured.Unstructured) {
	turn := func(obj *unstructured.Unstructured) int {
		id := entryOf(obj).id()
		return max(slices.Index(r.unwritten, id), slices.Index(r.unwritten, readAtStart[id]))
	}
	slices.SortStableFunc(objects, func(a, b *unstructured.Unstructured) int { return cmp.Compare(turn(a), turn(b)) })
}
