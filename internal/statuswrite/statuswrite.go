// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package statuswrite writes a controller's part of an object's status, by the rules of docs/decisions/independent-controllers.md and docs/decisions/conditions-report-availability.md.
// The generation that a condition describes is its writer's to set.
package statuswrite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
)

const writeTimeout = 10 * time.Second

func FirstPass(cp *lodiav1alpha1.ControlPlane, conditionType string) metav1.Condition {
	return metav1.Condition{Type: conditionType, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonReconciling, Message: "the first pass has not finished", ObservedGeneration: cp.Generation}
}

func TrueAt(cp *lodiav1alpha1.ControlPlane, conditionType string) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == cp.Generation
}

// Wait is the condition of a writer that waits: what it said of an earlier generation stands until it can say something of this one.
func Wait(cp *lodiav1alpha1.ControlPlane, kept *metav1.Condition, waiting metav1.Condition) metav1.Condition {
	if kept != nil && kept.ObservedGeneration < cp.Generation {
		return *kept
	}
	return waiting
}

// Described is the generation at which a held pass and a refusal report, so that an owner's edit does not read as taken up.
func Described(cp *lodiav1alpha1.ControlPlane, conditionType string) int64 {
	if c := meta.FindStatusCondition(cp.Status.Conditions, conditionType); c != nil {
		return c.ObservedGeneration
	}
	return cp.Generation
}

// Refusing is c, the condition of what exists and serves, while refused stands.
func Refusing(c, refused metav1.Condition) metav1.Condition {
	if c.Status == metav1.ConditionTrue {
		c.Reason = refused.Reason
	}
	c.Message += "; " + refused.Message
	return c
}

// Tried is c with what the dry run of a held pass found: the writes that would be refused, and untried, those that no dry run can try
// (docs/decisions/held-writes-by-dry-run.md).
func Tried(c metav1.Condition, refused, untried string) metav1.Condition {
	for _, found := range []metav1.Condition{{Reason: lodiav1alpha1.ReasonRefused, Message: refused}, {Reason: lodiav1alpha1.ReasonRefusedBeforeHold, Message: untried}} {
		if found.Message == "" {
			continue
		}
		// What is refused already gives the reason.
		if slices.Contains(contract.Refusals(), c.Reason) {
			found.Reason = c.Reason
		}
		c = Refusing(c, found)
	}
	return c
}

// Writer writes one controller's part of an object's status, and records an event for each transition.
type Writer struct {
	Client client.Client
	// Reader, which must not be a cache, has a write that conflicted tried once more over a live copy.
	// A controller whose status holds decisions leaves it out: its pass comes back and decides again.
	Reader  client.Reader
	Manager string
	// Events records nothing when nil.
	Events events.EventRecorder
	// Writes records nothing when nil.
	Writes *consistency.Writes
}

// Write sends what set changes, and returns the object as that left it.
// Its argument read is the whole object as the pass read it, everybody's conditions included, or as the pass's last write left it.
// A conflict that it returns is for consistency.ComeBack.
func Write[T client.Object](ctx context.Context, w Writer, read T, set func(T)) (T, error) {
	defer writing.take(ctx, read.GetUID())()
	ctx, cancel, err := ownDeadline(ctx)
	if err != nil {
		return read, err
	}
	defer cancel()
	gvk, err := w.Client.GroupVersionKindFor(read)
	if err != nil {
		return read, err
	}
	p := part[T]{Writer: w, gvk: gvk, read: read, set: set}
	over := read
	if w.Reader != nil {
		cached, err := p.reread(ctx, w.Client)
		if err != nil {
			return read, err
		}
		if order, err := resourceversion.CompareResourceVersion(cached.GetResourceVersion(), read.GetResourceVersion()); err == nil && order > 0 {
			over = cached
		}
	}
	for tried := false; ; tried = true {
		patch, err := p.patch(over)
		if err != nil || patch == nil {
			return over, err
		}
		written, err := p.send(ctx, over, patch)
		if tried || w.Reader == nil || !apierrors.IsConflict(err) {
			return written, err
		}
		if over, err = p.reread(ctx, w.Reader); err != nil {
			return read, err
		}
	}
}

// part is what one call of Write lays over a copy.
type part[T client.Object] struct {
	Writer
	gvk  schema.GroupVersionKind
	read T
	set  func(T)
}

// empty takes an answer, since a decoder leaves in an object what the answer lacks.
func (p part[T]) empty() (T, error) {
	obj, err := p.Client.Scheme().New(p.gvk)
	if err != nil {
		return p.read, err
	}
	return obj.(T), nil
}

func (p part[T]) reread(ctx context.Context, reader client.Reader) (T, error) {
	current, err := p.empty()
	if err != nil {
		return p.read, err
	}
	return current, reader.Get(ctx, client.ObjectKeyFromObject(p.read), current)
}

// patch is locked on over, and nil where set changes nothing.
func (p part[T]) patch(over T) ([]byte, error) {
	if over.GetUID() != p.read.GetUID() {
		return nil, p.conflict(fmt.Errorf("its UID is %s and not %s", over.GetUID(), p.read.GetUID()))
	}
	changed := over.DeepCopyObject().(T)
	p.set(changed)
	all := *conditions(changed)
	for i := range all {
		all[i].Message = cut(all[i].Message)
	}
	patch, err := client.MergeFromWithOptions(over, client.MergeFromWithOptimisticLock{}).Data(changed)
	if err != nil {
		return nil, err
	}
	if fields, err := statusOf(patch); err != nil || len(fields) == 0 {
		return nil, err
	}
	return patch, p.overtaken(over, changed)
}

// overtaken is a conflict where the patch would change what is not in over as the pass read it: another process of the same controller has written.
func (p part[T]) overtaken(over, changed T) error {
	if over.GetResourceVersion() == p.read.GetResourceVersion() {
		return nil
	}
	would, err := differing(over, changed)
	if err != nil {
		return err
	}
	since, err := differing(p.read, over)
	if err != nil {
		return err
	}
	both := would.Intersection(since)
	if both.Len() == 0 {
		return nil
	}
	// The next pass has to decide from what that process wrote, which over holds.
	p.wrote(over, nil)
	return p.conflict(fmt.Errorf("its status has changed since it was read: %s", strings.Join(sets.List(both), ", ")))
}

func (p part[T]) conflict(why error) error {
	return consistency.Locked(apierrors.NewConflict(schema.GroupResource{Group: p.gvk.Group, Resource: p.gvk.Kind}, p.read.GetName(), why))
}

func (p part[T]) send(ctx context.Context, over T, patch []byte) (T, error) {
	written, err := p.empty()
	if err != nil {
		return over, err
	}
	written.SetNamespace(over.GetNamespace())
	written.SetName(over.GetName())
	if err := consistency.Locked(p.Client.Status().Patch(ctx, written, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(p.Manager))); err != nil {
		p.wrote(over, err)
		return over, err
	}
	p.wrote(written, nil)
	p.record(p.gvk.Kind, *conditions(over), written)
	return written, nil
}

func (w Writer) wrote(obj client.Object, err error) {
	if w.Writes != nil {
		w.Writes.Wrote(obj, err)
	}
}

// differing names the fields of the status, and the conditions by their types, in which b is not as a.
func differing(a, b client.Object) (sets.Set[string], error) {
	patch, err := client.MergeFrom(a).Data(b)
	if err != nil {
		return nil, err
	}
	fields, err := statusOf(patch)
	if err != nil {
		return nil, err
	}
	names := sets.KeySet(fields).Delete("conditions")
	for _, c := range slices.Concat(*conditions(a), *conditions(b)) {
		if !equality.Semantic.DeepEqual(meta.FindStatusCondition(*conditions(a), c.Type), meta.FindStatusCondition(*conditions(b), c.Type)) {
			names.Insert(c.Type)
		}
	}
	return names, nil
}

func statusOf(patch []byte) (map[string]json.RawMessage, error) {
	var object struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	err := json.Unmarshal(patch, &object)
	return object.Status, err
}

func conditions(obj client.Object) *[]metav1.Condition {
	switch obj := obj.(type) {
	case *lodiav1alpha1.ControlPlane:
		return &obj.Status.Conditions
	case *lodiav1alpha1.Backup:
		return &obj.Status.Conditions
	case *lodiav1alpha1.KubeconfigRequest:
		return &obj.Status.Conditions
	case *lodiav1alpha1.ComponentCredential:
		return &obj.Status.Conditions
	case *lodiav1alpha1.CredentialRotation:
		return &obj.Status.Conditions
	}
	panic(fmt.Sprintf("Lodia writes no conditions into %T", obj))
}

// maxMessage is the API's bound, in characters (k8s.io/apimachinery@v0.37.3 pkg/apis/meta/v1/types.go#L1693).
const maxMessage = 32768

func cut(message string) string {
	n := 0
	for i := range message {
		if n == maxMessage {
			return message[:i]
		}
		n++
	}
	return message
}

// ownDeadline lets a pass that has used up its timeout still say why.
// One that was cancelled, by the manager's shutdown, observed nothing to report.
func ownDeadline(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); errors.Is(err, context.Canceled) {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	return ctx, cancel, nil
}

func (w Writer) record(kind string, replaced []metav1.Condition, written client.Object) {
	if w.Events == nil {
		return
	}
	// Without the resourceVersion, or client-go would not fold a repeat into a series.
	regarding := &corev1.ObjectReference{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: kind, Namespace: written.GetNamespace(), Name: written.GetName(), UID: written.GetUID()}
	for _, c := range *conditions(written) {
		previous := meta.FindStatusCondition(replaced, c.Type)
		if previous == nil && c.Reason == lodiav1alpha1.ReasonReconciling || previous != nil && previous.Status == c.Status && previous.Reason == c.Reason {
			continue
		}
		w.Events.Eventf(regarding, nil, eventType(previous, c.Reason), c.Reason, c.Type, "%s", note(c.Message))
	}
}

// eventType goes by the rule at api/v1alpha1's WarningReasons.
func eventType(replaced *metav1.Condition, reason string) string {
	group, warning := lodiav1alpha1.WarningReasons[reason]
	switch {
	case !warning:
		return corev1.EventTypeNormal
	case group == lodiav1alpha1.WarningFailure:
		return corev1.EventTypeWarning
	case replaced == nil:
		return corev1.EventTypeNormal
	case replaced.Status == metav1.ConditionTrue:
		return corev1.EventTypeWarning
	}
	if _, listed := lodiav1alpha1.WarningReasons[replaced.Reason]; listed || passing(replaced.Reason) {
		return corev1.EventTypeNormal
	}
	return corev1.EventTypeWarning
}

func passing(reason string) bool {
	switch reason {
	case lodiav1alpha1.ReasonReconciling, lodiav1alpha1.ReasonLatestGenerationNotObserved,
		lodiav1alpha1.ReasonProvisioning, lodiav1alpha1.ReasonRestoring, lodiav1alpha1.ReasonRolloutPending, lodiav1alpha1.ReasonDeleting,
		lodiav1alpha1.ReasonApplying, lodiav1alpha1.ReasonBinding, lodiav1alpha1.ReasonIssuing,
		lodiav1alpha1.ReasonAwaitingRelease, lodiav1alpha1.ReasonSourceExists:
		return true
	}
	return strings.HasPrefix(reason, "WaitingFor")
}

// noteLimit is the API server's, in bytes
// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/apis/core/validation/events.go#L33-L38).
const noteLimit = 1024

func note(message string) string {
	if len(message) <= noteLimit {
		return message
	}
	cut := noteLimit
	for cut > 0 && !utf8.RuneStart(message[cut]) {
		cut--
	}
	return message[:cut]
}
