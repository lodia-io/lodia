// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	inventoryName = "lodia-inventory"
	inventoryKey  = "objects"
)

// entry is an object in the inventory. At another version it is the same one.
type entry struct {
	Group     string `json:"group"`
	Version   string `json:"version"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
}

// String is on one line, whatever the tenant's administrator writes into the inventory.
func (e entry) String() string {
	if e.Namespace == "" {
		return apistatus.Line(e.Kind + " " + e.Name)
	}
	return apistatus.Line(e.Kind + " " + e.Namespace + "/" + e.Name)
}

// id is e without its version, for a key.
func (e entry) id() entry {
	e.Version = ""
	return e
}

func compareEntries(a, b entry) int {
	return cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
}

func entryOf(obj *unstructured.Unstructured) entry {
	gvk := obj.GroupVersionKind()
	return entry{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind, Namespace: obj.GetNamespace(), Name: obj.GetName()}
}

func entriesOf(objects []*unstructured.Unstructured) []entry {
	out := make([]entry, 0, len(objects))
	for _, obj := range objects {
		out = append(out, entryOf(obj))
	}
	return out
}

func contains(entries []entry, e entry) bool {
	return slices.ContainsFunc(entries, func(o entry) bool { return compareEntries(o, e) == 0 })
}

func union(lists ...[]entry) []entry {
	var out []entry
	for _, list := range lists {
		for _, e := range list {
			if !contains(out, e) {
				out = append(out, e)
			}
		}
	}
	slices.SortFunc(out, compareEntries)
	return out
}

func stale(previous, desired []entry) []entry {
	var out []entry
	for _, e := range previous {
		if !contains(desired, e) {
			out = append(out, e)
		}
	}
	return out
}

type failure struct {
	entry entry
	// reason and verdict are empty where the tenant did not answer.
	reason, verdict string
	err             error
}

func (f *failure) Error() string {
	return fmt.Sprintf("%s: %v", f.entry, f.err)
}

func (f *failure) Unwrap() error {
	return f.err
}

func failed(e entry, err error) *failure {
	f := &failure{entry: e, err: err}
	if apistatus.Refused(err) {
		f.reason, f.verdict = lodiav1alpha1.ReasonRefused, tenantclient.Refused(err)
	}
	return f
}

func inventoryEntry() entry {
	return entry{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: inventoryName}
}

func readInventory(ctx context.Context, a tenantAPI) ([]entry, error) {
	body, err := a.read(ctx, inventoryEntry())
	if err != nil {
		return nil, failed(inventoryEntry(), err)
	}
	if body == nil {
		return nil, nil
	}
	stored, err := tenantclient.Decode(body, nil, inventoryFrom)
	if err != nil {
		return nil, &failure{entry: inventoryEntry(), reason: lodiav1alpha1.ReasonApplying, verdict: "cannot be read: delete it, and Lodia writes a new one", err: err}
	}
	return stored.entries, nil
}

func writeInventory(ctx context.Context, a tenantAPI, entries []entry) error {
	data, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	cm := corev1ac.ConfigMap(inventoryName, metav1.NamespaceSystem).
		WithLabels(map[string]string{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy}).
		WithData(map[string]string{inventoryKey: string(data)})
	body, err := json.Marshal(cm)
	if err != nil {
		return err
	}
	if _, err := a.send(ctx, inventoryEntry(), body); err != nil {
		return failed(inventoryEntry(), err)
	}
	return nil
}

// foreignObject has the name of one of the render, and Lodia never applied it.
type foreignObject struct {
	entry
	managers managers
}

// owners names the field managers, which tell a person whether it helps to delete the object: one that a tool applies comes back.
func (o foreignObject) owners() string {
	if len(o.managers.names) == 0 {
		return "it has no field manager"
	}
	names := make([]string, 0, len(o.managers.names))
	for _, name := range o.managers.names {
		names = append(names, apistatus.Line(name))
	}
	named := "its field managers are " + strings.Join(names, ", ")
	if more := o.managers.more(); more > 0 {
		named += fmt.Sprintf(" and %d more entries", more)
	}
	return named
}

func isForeign(others []foreignObject, e entry) bool {
	return slices.ContainsFunc(others, func(o foreignObject) bool { return compareEntries(o.entry, e) == 0 })
}

func foreign(ctx context.Context, a tenantAPI, objects []*unstructured.Unstructured, previous []entry) ([]foreignObject, error) {
	var others []foreignObject
	for _, obj := range objects {
		e := entryOf(obj)
		// What takes the place of an object in the inventory is written over.
		if contains(previous, e) {
			continue
		}
		existing, err := a.look(ctx, e, obj.Object)
		switch {
		case err != nil:
			return nil, err
		case existing != nil && !existing.applied:
			others = append(others, foreignObject{entry: e, managers: existing.managers})
		}
	}
	slices.SortFunc(others, func(a, b foreignObject) int { return compareEntries(a.entry, b.entry) })
	return others, nil
}

func prune(ctx context.Context, a tenantAPI, e entry) error {
	// The tenant's administrator can write any object into the inventory.
	// Lodia deletes only what it applied itself, and never a binding that gives it its rights.
	if isBinding(e) {
		return nil
	}
	// Again, since the delete is conditional on what it reads, and the pass may have looked long before.
	existing, err := a.lookAgain(ctx, e, nil)
	if err != nil || existing == nil || !existing.applied {
		return err
	}
	if err := a.delete(ctx, e, existing); err != nil && !apierrors.IsNotFound(err) {
		return failed(e, err)
	}
	return nil
}

// applyInventory goes on past an object that the tenant refuses.
// It prunes only where the tenant refused no apply, and goes on past a refused prune, too.
// It returns the objects of other owners, the refusals, what is applied, and the failure that stopped it.
// After the first apply that is the lack of an answer alone.
func applyInventory(ctx context.Context, a tenantAPI, objects []*unstructured.Unstructured) ([]foreignObject, []*failure, []entry, error) {
	previous, err := readInventory(ctx, a)
	if err != nil {
		return nil, nil, nil, err
	}
	previous = union(previous)
	others, err := foreign(ctx, a, objects, previous)
	if err != nil {
		return nil, nil, nil, err
	}
	var desired []entry
	var writes []*unstructured.Unstructured
	for _, obj := range objects {
		if e := entryOf(obj); !isForeign(others, e) {
			desired, writes = append(desired, e), append(writes, obj)
		}
	}
	desired = union(desired)
	stored := previous
	// Before an object is first written, so that a pass that stops anywhere leaves none that a later one could not prune.
	if both := union(desired, previous); !slices.Equal(both, previous) {
		if err := writeInventory(ctx, a, both); err != nil {
			return nil, nil, nil, err
		}
		stored = both
	}
	var refused []*failure
	past := func(err error) error {
		if f, ok := errors.AsType[*failure](err); ok && f.verdict != "" {
			refused = append(refused, f)
			return nil
		}
		return err
	}
	a.kept.inTurn(writes)
	var applied []entry
	for _, obj := range writes {
		file := readAtStart[entryOf(obj).id()]
		hasFile := !isForeign(others, file) && !slices.ContainsFunc(refused, func(f *failure) bool { return f.entry.id() == file })
		err := a.apply(ctx, obj, hasFile)
		if err == nil {
			applied = append(applied, entryOf(obj))
		} else if past(err) != nil {
			return others, refused, applied, err
		}
	}
	if len(refused) > 0 {
		return others, refused, applied, nil
	}
	for _, e := range stale(previous, desired) {
		if err := past(prune(ctx, a, e)); err != nil {
			return others, refused, applied, err
		}
	}
	if len(refused) == 0 && !slices.Equal(desired, stored) {
		err := past(writeInventory(ctx, a, desired))
		return others, refused, applied, err
	}
	return others, refused, applied, nil
}

// heldInventory returns the stored inventory, what the tenant lacks of it, and what another owner keeps of the render.
// The bool says that it lists something, and that Lodia applied all the rest of it.
func heldInventory(ctx context.Context, a tenantAPI, objects []*unstructured.Unstructured) ([]entry, []*unstructured.Unstructured, []foreignObject, bool, error) {
	listed, err := readInventory(ctx, a)
	if err != nil || objects == nil {
		return union(listed), nil, nil, false, err
	}
	listed = union(listed)
	applied := len(listed) > 0
	var missing []*unstructured.Unstructured
	for _, e := range listed {
		i := slices.IndexFunc(objects, func(obj *unstructured.Unstructured) bool { return compareEntries(entryOf(obj), e) == 0 })
		var rendered map[string]any
		if i >= 0 {
			rendered = objects[i].Object
		}
		existing, err := a.look(ctx, e, rendered)
		if err != nil {
			return nil, nil, nil, false, err
		}
		switch {
		case existing == nil && i >= 0:
			missing = append(missing, objects[i])
		case existing == nil || !existing.applied:
			applied = false
		}
	}
	others, err := foreign(ctx, a, objects, listed)
	if err != nil {
		return nil, nil, nil, false, err
	}
	return listed, missing, others, applied, nil
}
