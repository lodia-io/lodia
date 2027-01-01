// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package objectwrite writes the objects that a controller renders for a tenant
// (docs/decisions/a-pass-starts-from-the-cache.md, docs/decisions/held-writes-by-dry-run.md).
package objectwrite

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/ownership"
)

// Writer is one controller's, built at the call from its Client, live reader, field manager and Memory.
type Writer struct {
	Client client.Client
	// Live must not be a cache.
	Live    client.Reader
	Manager string
	Memory  *Memory
}

// Memory is what a controller's passes over a tenant leave the next one.
type Memory struct {
	mu      sync.Mutex
	tenants map[types.NamespacedName]*memory
}

type memory struct {
	// applied is what the last apply of each object left, but for one that was refused, failed or deleted since.
	applied map[object]applied
	// unwritten are the objects whose last write was refused or failed, that of the latest last.
	unwritten []object
	// verdicts are of the objects that a condition reports.
	verdicts map[object]verdict
	// whole are, by condition, the objects of its last whole render.
	whole map[string][]object
}

type object struct {
	kind schema.GroupKind
	key  types.NamespacedName
	// apart is Object.Apart.
	apart bool
}

func objectOf(obj client.Object) object {
	return object{kind: obj.GetObjectKind().GroupVersionKind().GroupKind(), key: client.ObjectKeyFromObject(obj)}
}

// Forget drops what is remembered of a tenant that is gone.
func (m *Memory) Forget(controlPlane types.NamespacedName) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tenants, controlPlane)
}

// of runs change over what is remembered of controlPlane.
func (m *Memory) of(controlPlane types.NamespacedName, change func(*memory)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tenants == nil {
		m.tenants = map[types.NamespacedName]*memory{}
	}
	if m.tenants[controlPlane] == nil {
		m.tenants[controlPlane] = &memory{applied: map[object]applied{}, verdicts: map[object]verdict{}, whole: map[string][]object{}}
	}
	change(m.tenants[controlPlane])
}

// Object is one that a controller renders for a tenant.
type Object struct {
	// Render is what the running revision makes of it, and what creates one that is missing, on a held tenant, too.
	// It is typed, or unstructured as an apply sends it.
	Render client.Object
	// Condition is the type of the condition that carries the object's refusal (Refusals), and empty where the caller reports that itself.
	Condition string
	// Held makes what a held pass creates in the place of a missing one, where that is not Render.
	Held func(context.Context) (client.Object, error)
	// Always has a held pass send Render over a stored one, too.
	Always bool
	// Repair is the merge patch that a held pass sends over a stored one, and nil where there is nothing to repair.
	// Any pass sends it over one that is left out, or whose apply was refused, unless a ConfigMap that the stored one mounts is missing or another owner's.
	// After an apply without a verdict none goes, since the next pass sends the whole one again.
	Repair func(stored client.Object) ([]byte, error)
	// Grant is what the grant would send, where that is not Render.
	Grant client.Object
	// Named is what a message calls the object where its kind and name do not say enough.
	Named string
	// Apart says that Judge is told of another write of the object than its apply, whose verdict stands beside that on the apply.
	Apart bool
}

// id is what the verdict on o is kept under.
func (o Object) id() object {
	id := objectOf(o.Render)
	id.apart = o.Apart
	return id
}

type Result struct {
	// Name is the object's kind and name.
	Name string
	// Stored is the object by the answer or the cache, as the cache represents its kind, and nil where this tenant has none.
	Stored client.Object
	// Applied says that it is stored as Render has it, whether that was sent or found so.
	Applied bool
	// Refused is the API server's answer, and Failed any other error.
	Refused, Failed error
	// Why ends the message on Refused, and is empty for the answer alone.
	Why string
	// Owner keeps the object in this tenant's place.
	Owner *metav1.OwnerReference
	// LeftOut says that it mounts a ConfigMap that did not get written, so nothing but its Repair can have been sent.
	LeftOut bool
}

func (r Result) Err() error { return cmp.Or(r.Refused, r.Failed) }

// Errors joins the refusals of results, and their other errors.
func Errors(results []Result) (refused, failed error) {
	for _, r := range results {
		refused, failed = errors.Join(refused, r.Refused), errors.Join(failed, r.Failed)
	}
	return refused, failed
}

// Pass holds the writes of one pass over one tenant.
type Pass struct {
	Writer
	controlPlane *lodiav1alpha1.ControlPlane
	held         bool
	// unwritten are what became of the ConfigMaps that this pass did not get written, or whose dry run was refused.
	unwritten map[object]Result
	// settled are the objects whose dry run would say nothing more, made those that the pass has created.
	settled, made map[object]bool
	// looked are the objects that the pass only looked at.
	looked map[object]bool
	// rendered is what the pass was handed, with the condition of each.
	rendered map[object]string
}

func (w Writer) Pass(controlPlane *lodiav1alpha1.ControlPlane, held bool) *Pass {
	return &Pass{Writer: w, controlPlane: controlPlane, held: held, unwritten: map[object]Result{}, settled: map[object]bool{}, made: map[object]bool{}, looked: map[object]bool{}, rendered: map[object]string{}}
}

// Apply writes objects in their order, but last those that the last pass did not get written, with what mounts them.
// A webhook that hangs then holds up nothing else of the tenant.
// It answers in the order of its arguments.
func (p *Pass) Apply(ctx context.Context, objects ...Object) []Result {
	results := make([]Result, len(objects))
	for _, i := range p.order(objects) {
		o := objects[i]
		result := p.look(ctx, o.Render)
		if result.Failed == nil && result.Owner == nil && (!result.LeftOut || result.Stored != nil && p.filesStored(result.Stored)) {
			p.write(ctx, o, &result)
		}
		p.Judge(o, result)
		results[i] = result
	}
	return results
}

// Look answers as Apply does, and writes nothing.
func (p *Pass) Look(ctx context.Context, objects ...Object) []Result {
	results := make([]Result, 0, len(objects))
	for _, o := range objects {
		result := p.look(ctx, o.Render)
		p.looked[objectOf(o.Render)] = true
		p.Judge(o, result)
		results = append(results, result)
	}
	return results
}

// Repair answers as Look does, and sends the Repair of each object that is stored with every ConfigMap that it mounts, those before it in objects.
// A refusal of it has a verdict of its own, which goes with the pass that has none to report (Whole).
func (p *Pass) Repair(ctx context.Context, objects ...Object) []Result {
	results := p.Look(ctx, objects...)
	var absent []object
	for i, o := range objects {
		stored := results[i].Stored
		if stored == nil {
			absent = append(absent, objectOf(o.Render))
			continue
		}
		if o.Repair == nil || slices.ContainsFunc(files(stored), func(file object) bool { return slices.Contains(absent, file) }) {
			continue
		}
		_, err := p.repair(ctx, o, stored)
		switch {
		case err == nil:
			continue
		case refused(err):
			results[i].Refused = err
		default:
			results[i].Failed = err
		}
		o.Named, o.Apart = "the restart of "+results[i].Name, true
		p.Judge(o, results[i])
	}
	return results
}

// Unchanged looks at o as Look does, and says whether it is stored as its last apply left it, whatever that sent.
func (p *Pass) Unchanged(ctx context.Context, o Object) bool {
	stored := p.Look(ctx, o)[0].Stored
	var last applied
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { last = m.applied[objectOf(o.Render)] })
	return stored != nil && last == appliedAs(p.Manager, last.content, stored)
}

// Judge takes how a write of o ended that the caller made by itself.
func (p *Pass) Judge(o Object, result Result) {
	id := o.id()
	p.rendered[id] = o.Condition
	p.judge(o, result)
	unwritten := result.Err() != nil || result.Owner != nil
	if unwritten {
		p.unwritten[id] = result
	}
	if unwritten || result.LeftOut {
		p.settled[id] = true
	}
}

func (p *Pass) order(objects []Object) []int {
	var unwritten []object
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { unwritten = slices.Clone(m.unwritten) })
	order, turns := make([]int, len(objects)), make([]int, len(objects))
	for i, o := range objects {
		order[i] = i
		for _, id := range append(files(o.Render), objectOf(o.Render)) {
			turns[i] = max(turns[i], slices.Index(unwritten, id)+1)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(turns[a], turns[b]) })
	return order
}

// unwrittenFiles are what became of the ConfigMaps that obj mounts and that this pass did not get written.
func (p *Pass) unwrittenFiles(obj client.Object) []Result {
	var out []Result
	for _, file := range files(obj) {
		if result, unwritten := p.unwritten[file]; unwritten {
			out = append(out, result)
		}
	}
	return out
}

// filesStored says that the pods of stored can restart on its own template: this pass found no file of that missing or another owner's.
func (p *Pass) filesStored(stored client.Object) bool {
	return !slices.ContainsFunc(p.unwrittenFiles(stored), func(file Result) bool { return file.Stored == nil })
}

// look goes by the cache alone.
func (p *Pass) look(ctx context.Context, obj client.Object) Result {
	result := Result{Name: kindAndName(obj), LeftOut: len(p.unwrittenFiles(obj)) > 0}
	current, err := p.empty(obj.GetObjectKind().GroupVersionKind())
	if err == nil {
		err = p.Client.Get(ctx, client.ObjectKeyFromObject(obj), current)
	}
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		result.Failed = fmt.Errorf("read %s: %w", result.Name, err)
	default:
		if result.Owner = ownership.ControlledElsewhere(current, p.controlPlane); result.Owner == nil {
			result.Stored = current
		}
	}
	return result
}

func (p *Pass) write(ctx context.Context, o Object, result *Result) {
	id := objectOf(o.Render)
	missing, expired := result.Stored == nil, ctx.Err() != nil
	render, stored, err := o.Render, result.Stored, error(nil)
	if missing && p.held && o.Held != nil {
		if render, err = o.Held(ctx); err != nil {
			result.Failed = err
			return
		}
	}
	whole := !result.LeftOut && (missing || !p.held || o.Always)
	switch {
	case whole:
		stored, err = p.apply(ctx, id, render, stored)
		result.Applied = err == nil
		p.made[id] = missing && err == nil
	case o.Repair != nil:
		stored, err = p.repair(ctx, o, stored)
	default:
		return
	}
	// One that the end of the pass kept from being sent keeps its turn.
	if !expired {
		p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) {
			m.unwritten = slices.DeleteFunc(m.unwritten, func(o object) bool { return o == id })
			if err != nil {
				delete(m.applied, id)
				m.unwritten = append(m.unwritten, id)
			}
		})
	}
	if err == nil {
		result.Stored = stored
		return
	}
	if missing && hasController(err) {
		var readErr error
		if result.Owner, readErr = p.keeper(ctx, o.Render); result.Owner != nil {
			return
		}
		err = errors.Join(err, readErr)
	}
	if !refused(err) {
		result.Failed = err
		return
	}
	var unrepaired error
	result.Why = apistatus.Why(err)
	if whole && !missing && o.Repair != nil && p.filesStored(result.Stored) {
		if stored, unrepaired = p.repair(ctx, o, result.Stored); unrepaired == nil {
			result.Stored = stored
		}
	}
	result.Refused = errors.Join(err, unrepaired)
}

// apply sends nothing while stored is as the last apply of the same content left it.
func (p *Pass) apply(ctx context.Context, id object, render, stored client.Object) (client.Object, error) {
	sent, err := content(render)
	if err != nil {
		return nil, err
	}
	sum, err := contentOf(sent)
	if err != nil {
		return nil, err
	}
	tenant := client.ObjectKeyFromObject(p.controlPlane)
	var last applied
	p.Memory.of(tenant, func(m *memory) { last = m.applied[id] })
	if stored != nil && last == appliedAs(p.Manager, sum, stored) {
		return stored, nil
	}
	answer, err := p.send(ctx, sent)
	if err != nil {
		return nil, err
	}
	p.Memory.of(tenant, func(m *memory) { m.applied[id] = appliedAs(p.Manager, sum, answer) })
	return answer, nil
}

// Send applies one object whole, and returns it by the answer, as the cache represents its kind.
// Nothing is remembered of it, so the next pass that applies it sends it, too.
func (w Writer) Send(ctx context.Context, obj client.Object) (client.Object, error) {
	sent, err := content(obj)
	if err != nil {
		return nil, err
	}
	return w.send(ctx, sent)
}

func (w Writer) send(ctx context.Context, sent *unstructured.Unstructured) (client.Object, error) {
	stored, err := w.empty(sent.GroupVersionKind())
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err == nil {
		err = w.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(sent), client.FieldOwner(w.Manager), client.ForceOwnership)
	}
	if sent.GetResourceVersion() != "" {
		err = consistency.Locked(err)
	}
	if err != nil {
		return nil, fmt.Errorf("apply %s: %w", kindAndName(sent), err)
	}
	return stored, runtime.DefaultUnstructuredConverter.FromUnstructured(sent.Object, stored)
}

func (p *Pass) repair(ctx context.Context, o Object, stored client.Object) (client.Object, error) {
	patch, err := o.Repair(stored)
	if err != nil || patch == nil {
		return stored, err
	}
	if err = ctx.Err(); err == nil {
		err = p.Client.Patch(ctx, stored, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(p.Manager))
	}
	if err != nil {
		return nil, fmt.Errorf("patch %s: %w", kindAndName(o.Render), err)
	}
	return stored, nil
}

// Delete deletes what the cache shows of this tenant's under obj's name.
func (p *Pass) Delete(ctx context.Context, obj client.Object) error {
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { delete(m.verdicts, objectOf(obj)) })
	found := p.look(ctx, obj)
	if found.Failed != nil || found.Stored == nil || !metav1.IsControlledBy(found.Stored, p.controlPlane) {
		return found.Failed
	}
	// The cache can still show it to the next pass, whose apply would be taken for one that changes nothing.
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { delete(m.applied, objectOf(obj)) })
	if err := client.IgnoreNotFound(p.Client.Delete(ctx, found.Stored, client.Preconditions{UID: new(found.Stored.GetUID())})); err != nil {
		return fmt.Errorf("delete %s: %w", found.Name, err)
	}
	return nil
}

// keeper is the owner of an object that the cache does not show, since it lacks Lodia's label.
func (p *Pass) keeper(ctx context.Context, obj client.Object) (*metav1.OwnerReference, error) {
	current := &metav1.PartialObjectMetadata{}
	current.SetGroupVersionKind(obj.GetObjectKind().GroupVersionKind())
	if err := p.Live.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return ownership.ControlledElsewhere(current, p.controlPlane), nil
}

// empty is an object to read from the cache, which holds ConfigMaps and Secrets as metadata alone.
func (w Writer) empty(gvk schema.GroupVersionKind) (client.Object, error) {
	switch gvk.GroupKind() {
	case schema.GroupKind{Kind: "ConfigMap"}, schema.GroupKind{Kind: "Secret"}:
		metadata := &metav1.PartialObjectMetadata{}
		metadata.SetGroupVersionKind(gvk)
		return metadata, nil
	}
	typed, err := w.Client.Scheme().New(gvk)
	if err != nil {
		return nil, err
	}
	obj, ok := typed.(client.Object)
	if !ok {
		return nil, fmt.Errorf("%s is no object", gvk.Kind)
	}
	return obj, nil
}

func content(obj client.Object) (*unstructured.Unstructured, error) {
	if rendered, ok := obj.(*unstructured.Unstructured); ok {
		return rendered.DeepCopy(), nil
	}
	fields, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, err
	}
	delete(fields, "status")
	dropNulls(fields)
	return &unstructured.Unstructured{Object: fields}, nil
}

// dropNulls removes the null fields that a typed object marshals, such as creationTimestamp, which an apply would claim.
func dropNulls(m map[string]any) {
	for k, v := range m {
		switch v := v.(type) {
		case nil:
			delete(m, k)
		case map[string]any:
			dropNulls(v)
		case []any:
			for _, item := range v {
				if item, ok := item.(map[string]any); ok {
					dropNulls(item)
				}
			}
		}
	}
}

// files are the ConfigMaps that a Deployment mounts, whose content its restart hash names.
func files(obj client.Object) []object {
	d, ok := obj.(*appsv1.Deployment)
	if !ok {
		return nil
	}
	var out []object
	for _, v := range d.Spec.Template.Spec.Volumes {
		if v.ConfigMap != nil {
			out = append(out, object{kind: schema.GroupKind{Kind: "ConfigMap"}, key: types.NamespacedName{Namespace: d.Namespace, Name: v.ConfigMap.Name}})
		}
	}
	return out
}

func kindAndName(obj client.Object) string {
	return obj.GetObjectKind().GroupVersionKind().Kind + " " + obj.GetName()
}

// Foreign says who keeps the object of result, which has an Owner.
func Foreign(result Result) string {
	return foreign([]string{ownership.ControlledBy(result.Name, result.Owner)})
}

func foreign(kept []string) string {
	gone := "that is gone"
	if len(kept) > 1 {
		gone = "those are gone"
	}
	return strings.Join(kept, ", ") + "; Lodia writes its own once " + gone + ", and a deleted ControlPlane's goes by itself"
}

// hasController says whether an apply was refused since another manager has written a controller
// (k8s.io/apimachinery@v0.37.4 pkg/api/validation/objectmeta.go#L97-L114).
func hasController(err error) bool {
	return hasCause(err, func(cause metav1.StatusCause) bool {
		return cause.Field == "metadata.ownerReferences" && strings.Contains(cause.Message, "Only one reference can have Controller set to true")
	})
}

// refused leaves out an apply that was refused for its UID: another object has taken the name since the cache read it.
func refused(err error) bool {
	return apistatus.Refused(err) && !hasCause(err, func(cause metav1.StatusCause) bool { return cause.Field == "metadata.uid" })
}

func hasCause(err error, is func(metav1.StatusCause) bool) bool {
	var status apierrors.APIStatus
	return errors.As(err, &status) && status.Status().Details != nil && slices.ContainsFunc(status.Status().Details.Causes, is)
}
