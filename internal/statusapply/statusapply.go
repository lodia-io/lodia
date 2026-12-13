// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package statusapply writes a controller's part of an object's status, by the
// rules of docs/decisions/independent-controllers.md and
// docs/decisions/conditions-report-availability.md. The generation that a
// condition describes is its writer's to set.
package statusapply

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/live"
	"go.lodia.io/lodia/internal/yamlsafe"
)

const writeTimeout = 10 * time.Second

func FirstPass(cp *lodiav1alpha1.ControlPlane, conditionType string) metav1.Condition {
	return metav1.Condition{Type: conditionType, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonReconciling, Message: "the first pass has not finished", ObservedGeneration: cp.Generation}
}

func TrueAt(cp *lodiav1alpha1.ControlPlane, conditionType string) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == cp.Generation
}

// Wait is the condition of a writer that waits: what it said of an earlier
// generation stands until it can say something of this one.
func Wait(cp *lodiav1alpha1.ControlPlane, kept *metav1.Condition, waiting metav1.Condition) metav1.Condition {
	if kept != nil && kept.ObservedGeneration < cp.Generation {
		return *kept
	}
	return waiting
}

// Described is the generation at which a held pass and a refusal report, so
// that an owner's edit does not read as taken up.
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

// Tried is c with what the dry run of a held pass found: the writes that would
// be refused, and untried, those that no dry run can try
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

func Differs(previous *metav1.Condition, c metav1.Condition) bool {
	// As the apply stores it, or a message with an escape would be written on
	// every pass.
	c = escaped(c)
	return previous == nil || previous.Status != c.Status || previous.Reason != c.Reason || previous.Message != c.Message || previous.ObservedGeneration != c.ObservedGeneration
}

// maxMessage is the API's bound, in characters
// (k8s.io/apimachinery@v0.37.3 pkg/apis/meta/v1/types.go#L1693).
const maxMessage = 32768

// escaped is for a message that quotes what Lodia does not choose, such as a
// tenant's Lease holder: an apply refuses some runes (yamlsafe).
func escaped(c metav1.Condition) metav1.Condition {
	c.Message = yamlsafe.Within(c.Message, maxMessage)
	return c
}

// Merge returns current with conditions in it, those conditions as an apply
// carries them, and whether one of them differs.
func Merge(current []metav1.Condition, conditions ...metav1.Condition) ([]metav1.Condition, []any, bool, error) {
	all := slices.Clone(current)
	changed := false
	applied := make([]any, 0, len(conditions))
	for _, c := range conditions {
		changed = changed || Differs(meta.FindStatusCondition(current, c.Type), c)
		meta.SetStatusCondition(&all, c)
		u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(meta.FindStatusCondition(all, c.Type))
		if err != nil {
			return nil, nil, false, err
		}
		applied = append(applied, u)
	}
	return all, applied, changed, nil
}

// Writer writes one controller's part of an object's status, and records an
// event for each transition.
type Writer struct {
	Client client.StatusClient
	// Reader must not be a cache.
	Reader  client.Reader
	Manager string
	// Events records nothing when nil.
	Events events.EventRecorder
}

// Apply writes desired, which has to hold every field and condition that the
// manager owns, since an apply that leaves one out removes it. With changed the
// caller says that a field other than the conditions differs.
func (w Writer) Apply(ctx context.Context, cp *lodiav1alpha1.ControlPlane, desired lodiav1alpha1.ControlPlaneStatus, changed bool) error {
	_, _, err := w.write(ctx, cp, desired, changed, "")
	return err
}

// ApplyVersion is ApplyInto locked on resourceVersion, unless that is empty,
// and returns the one that its write left. A locked write reads nothing first:
// it conflicts once the object has changed, or is another of the name. So cp's
// conditions have to be the API server's at that version.
func (w Writer) ApplyVersion(ctx context.Context, cp *lodiav1alpha1.ControlPlane, desired lodiav1alpha1.ControlPlaneStatus, changed bool, resourceVersion string) (string, error) {
	written, version, err := w.write(ctx, cp, desired, changed, resourceVersion)
	if written != nil {
		cp.Status.Conditions = written
	}
	return version, err
}

// ApplyInto is Apply for a writer that goes on from the conditions that it
// wrote: it leaves them in cp.
func (w Writer) ApplyInto(ctx context.Context, cp *lodiav1alpha1.ControlPlane, desired lodiav1alpha1.ControlPlaneStatus, changed bool) error {
	written, _, err := w.write(ctx, cp, desired, changed, "")
	if written != nil {
		cp.Status.Conditions = written
	}
	return err
}

// Live is live.Object with a deadline of its own, so that a pass which has used
// up its time can still say why.
func Live(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*lodiav1alpha1.ControlPlane, error) {
	ctx, cancel, err := ownDeadline(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	return live.Object(ctx, reader, cp)
}

// write returns cp's conditions after it, nil where it wrote none, and the
// resourceVersion that it left.
func (w Writer) write(ctx context.Context, cp *lodiav1alpha1.ControlPlane, desired lodiav1alpha1.ControlPlaneStatus, changed bool, resourceVersion string) ([]metav1.Condition, string, error) {
	ctx, cancel, err := ownDeadline(ctx)
	if err != nil {
		return nil, "", err
	}
	defer cancel()
	if !changed && !slices.ContainsFunc(desired.Conditions, func(c metav1.Condition) bool {
		return Differs(meta.FindStatusCondition(cp.Status.Conditions, c.Type), c)
	}) {
		return nil, "", nil
	}
	read := cp
	if resourceVersion == "" {
		conditionTypes := make([]string, 0, len(desired.Conditions))
		for _, c := range desired.Conditions {
			conditionTypes = append(conditionTypes, c.Type)
		}
		read = cp.DeepCopy()
		// This fails for another UID, as while the cache holds a deleted
		// predecessor. A metadata.uid in the apply would not stop the write,
		// since a custom resource's status update takes the stored metadata
		// (k8s.io/apiextensions-apiserver@v0.37.0 pkg/registry/customresource/status_strategy.go#L81).
		if err := live.Conditions(ctx, w.Reader, read, conditionTypes...); err != nil {
			return nil, "", err
		}
	}
	conditions := slices.Clone(desired.Conditions)
	for i, c := range conditions {
		conditions[i] = escaped(c)
		// A writer tells its first pass from the cache, which can be behind its
		// own last write.
		first := FirstPass(cp, c.Type)
		if held := meta.FindStatusCondition(read.Status.Conditions, c.Type); held != nil && !Differs(&first, c) && held.Reason != c.Reason {
			conditions[i] = *held
		}
	}
	all, applied, conditionsChanged, err := Merge(read.Status.Conditions, conditions...)
	if err != nil {
		return nil, "", err
	}
	if !changed && !conditionsChanged {
		return nil, "", nil
	}
	fields, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&desired)
	if err != nil {
		return nil, "", err
	}
	fields["conditions"] = applied
	metadata := map[string]any{"name": cp.Name, "namespace": cp.Namespace}
	if resourceVersion != "" {
		metadata["resourceVersion"] = resourceVersion
	}
	version, err := w.apply(ctx, "ControlPlane", metadata, fields)
	if err != nil {
		return nil, "", err
	}
	w.record("ControlPlane", cp, read.Status.Conditions, conditions)
	return all, version, nil
}

// ApplyLocked is for a kind with one writer: a write from a stale copy
// conflicts, and the watch brings another pass. Its argument read has to be
// obj's conditions at that resourceVersion.
func (w Writer) ApplyLocked(ctx context.Context, kind string, obj client.Object, read []metav1.Condition, fields map[string]any, conditions ...metav1.Condition) error {
	ctx, cancel, err := ownDeadline(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	conditions = slices.Clone(conditions)
	applied := make([]any, 0, len(conditions))
	for i := range conditions {
		conditions[i] = escaped(conditions[i])
		u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&conditions[i])
		if err != nil {
			return err
		}
		applied = append(applied, u)
	}
	status := maps.Clone(fields)
	status["conditions"] = applied
	if _, err := w.apply(ctx, kind, map[string]any{"name": obj.GetName(), "namespace": obj.GetNamespace(), "resourceVersion": obj.GetResourceVersion()}, status); err != nil {
		return err
	}
	w.record(kind, obj, read, conditions)
	return nil
}

// ownDeadline lets a pass that has used up its timeout still say why. One that
// was cancelled, by the manager's shutdown, observed nothing to report.
func ownDeadline(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); errors.Is(err, context.Canceled) {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	return ctx, cancel, nil
}

func (w Writer) apply(ctx context.Context, kind string, metadata, fields map[string]any) (string, error) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       kind,
		"metadata":   metadata,
		"status":     fields,
	}}
	err := w.Client.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(w.Manager), client.ForceOwnership)
	return u.GetResourceVersion(), err
}

func (w Writer) record(kind string, obj metav1.Object, replaced []metav1.Condition, written []metav1.Condition) {
	if w.Events == nil {
		return
	}
	// Without the resourceVersion, or client-go would not fold a repeat into a
	// series.
	regarding := &corev1.ObjectReference{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: kind, Namespace: obj.GetNamespace(), Name: obj.GetName(), UID: obj.GetUID()}
	for _, c := range written {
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
