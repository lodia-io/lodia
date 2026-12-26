// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package statuswrite writes a controller's part of an object's status, and its finalizers in the same turns, by the rules of docs/decisions/independent-controllers.md and docs/decisions/conditions-report-availability.md.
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
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
)

const writeTimeout = 10 * time.Second

func FirstPass(cp *lodiav1alpha1.ControlPlane, conditionType string) metav1.Condition {
	return metav1.Condition{Type: conditionType, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonReconciling, Message: "the first pass has not finished", ObservedGeneration: cp.Generation}
}

func TrueAt(cp *lodiav1alpha1.ControlPlane, conditionType string) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == cp.Generation
}

// Refusing is c, the condition of what exists and serves, while refused stands.
func Refusing(c, refused metav1.Condition) metav1.Condition {
	if c.Status == metav1.ConditionTrue {
		c.Reason = refused.Reason
	}
	c.Message += "; " + refused.Message
	return c
}

// Writer writes one controller's part of an object's status, and records each transition by an event and a line of the log.
// The logger of the ctx has to name the object.
type Writer struct {
	Client  client.Client
	Manager string
	// Without Events nothing is recorded, in the log neither.
	Events events.EventRecorder
}

// Write sends what set changes, and returns the object as that left it.
// Its argument read is the whole object as the pass read it, everybody's conditions included, or as the pass's last write left it.
// The write goes over the newest of that copy, the cached one and what the last write of this process left.
// A conflict that it returns is for consistency.ComeBack.
func Write[T client.Object](ctx context.Context, w Writer, read T, set func(T)) (T, error) {
	return part[T]{Writer: w, read: read, set: set, send: func(ctx context.Context, written T, patch client.Patch) error {
		return w.Client.Status().Patch(ctx, written, patch, client.FieldOwner(w.Manager))
	}}.write(ctx)
}

// Finalizers does the same with what set changes of the finalizers, which a patch of the status cannot carry.
func Finalizers[T client.Object](ctx context.Context, w Writer, read T, set func(T)) (T, error) {
	return part[T]{Writer: w, read: read, set: set, send: func(ctx context.Context, written T, patch client.Patch) error {
		return w.Client.Patch(ctx, written, patch, client.FieldOwner(w.Manager))
	}}.write(ctx)
}

// part is what one call lays over a copy.
type part[T client.Object] struct {
	Writer
	gvk  schema.GroupVersionKind
	read T
	set  func(T)
	send func(ctx context.Context, written T, patch client.Patch) error
}

func (p part[T]) write(ctx context.Context) (T, error) {
	defer writing.take(ctx, p.read.GetUID())()
	ctx, cancel, err := ownDeadline(ctx)
	if err != nil {
		return p.read, err
	}
	defer cancel()
	if p.gvk, err = p.Client.GroupVersionKindFor(p.read); err != nil {
		return p.read, err
	}
	over, err := p.newest(ctx)
	if err != nil {
		return p.read, err
	}
	patch, err := p.patch(over)
	if err != nil || patch == nil {
		return over, err
	}
	written, err := p.empty()
	if err != nil {
		return over, err
	}
	written.SetNamespace(over.GetNamespace())
	written.SetName(over.GetName())
	if err := consistency.Locked(p.send(ctx, written, client.RawPatch(types.MergePatchType, patch))); err != nil {
		return over, err
	}
	writing.keep(written)
	p.record(ctx, p.gvk.Kind, *conditions(over), written)
	return written, nil
}

// empty takes an answer, since a decoder leaves in an object what the answer lacks.
func (p part[T]) empty() (T, error) {
	obj, err := p.Client.Scheme().New(p.gvk)
	if err != nil {
		return p.read, err
	}
	return obj.(T), nil
}

func (p part[T]) newest(ctx context.Context) (T, error) {
	cached, err := p.empty()
	if err != nil {
		return p.read, err
	}
	// An object that the cache lacks may be too new for it, and the API server says whether it is gone.
	if err := client.IgnoreNotFound(p.Client.Get(ctx, client.ObjectKeyFromObject(p.read), cached)); err != nil {
		return p.read, err
	}
	copies := []T{cached}
	if left, ok := writing.last(p.read.GetUID()).(T); ok {
		copies = append(copies, left)
	}
	newest := p.read
	for _, c := range copies {
		if order, err := resourceversion.CompareResourceVersion(c.GetResourceVersion(), newest.GetResourceVersion()); err == nil && order > 0 {
			newest = c
		}
	}
	return newest, nil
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
	// Without a change it holds the version of its lock alone.
	if metadata, fields, err := fieldsOf(patch); err != nil || len(metadata) == 1 && len(fields) == 0 {
		return nil, err
	}
	return patch, p.overtaken(over, changed)
}

// overtaken is a conflict where the patch would change what is not in over as the pass read it: another pass of the same controller has written since.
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
	return p.conflict(fmt.Errorf("its status has changed since it was read: %s", strings.Join(sets.List(both), ", ")))
}

func (p part[T]) conflict(why error) error {
	return consistency.Locked(apierrors.NewConflict(schema.GroupResource{Group: p.gvk.Group, Resource: p.gvk.Kind}, p.read.GetName(), why))
}

// differing names the fields of the status, and the conditions by their types, in which b is not as a.
func differing(a, b client.Object) (sets.Set[string], error) {
	patch, err := client.MergeFrom(a).Data(b)
	if err != nil {
		return nil, err
	}
	_, fields, err := fieldsOf(patch)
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

func fieldsOf(patch []byte) (metadata, status map[string]json.RawMessage, err error) {
	var object struct {
		Metadata map[string]json.RawMessage `json:"metadata"`
		Status   map[string]json.RawMessage `json:"status"`
	}
	err = json.Unmarshal(patch, &object)
	return object.Metadata, object.Status, err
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

// ellipsis marks what is cut.
const ellipsis = "…"

func cut(message string) string {
	n, last := 0, 0
	for i := range message {
		switch n {
		case maxMessage - 1:
			last = i
		case maxMessage:
			return message[:last] + ellipsis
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

func (w Writer) record(ctx context.Context, kind string, replaced []metav1.Condition, written client.Object) {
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
		logf.FromContext(ctx).Info("condition changed", "type", c.Type, "status", c.Status, "reason", c.Reason, "message", c.Message)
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
	cut := noteLimit - len(ellipsis)
	for cut > 0 && !utf8.RuneStart(message[cut]) {
		cut--
	}
	return message[:cut] + ellipsis
}
