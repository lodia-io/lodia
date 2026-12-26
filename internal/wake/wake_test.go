// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package wake_test

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/wake"
)

var watch = wake.On(func(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionReady: wake.Whole, lodiav1alpha1.ConditionAccessReady: wake.Status})
	return c
}, func(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	c.Status.Conditions = wake.Conditions(c, map[string]wake.Part{lodiav1alpha1.ConditionReady: wake.Status, lodiav1alpha1.ConditionAccessReady: wake.True})
	return c
})

func controlPlane() *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: "a", Generation: 1, ResourceVersion: "1", Finalizers: []string{lodiav1alpha1.DatastoreFinalizer}},
		Status: lodiav1alpha1.ControlPlaneStatus{Conditions: []metav1.Condition{
			{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: "Example", Message: "a", ObservedGeneration: 1},
			{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: "Example", Message: "a", ObservedGeneration: 1},
		}},
	}
}

func TestACreationADeletionAndAGenericEventWake(t *testing.T) {
	if !watch.Create(event.CreateEvent{Object: controlPlane()}) || !watch.Delete(event.DeleteEvent{Object: controlPlane()}) || !watch.Generic(event.GenericEvent{Object: controlPlane()}) {
		t.Error("a creation, a deletion or a generic event does not wake")
	}
}

func TestAnUpdateWakesOnlyForWhatIsLeftOnceCleared(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*lodiav1alpha1.ControlPlane)
		wakes  bool
	}{
		{"a resync, which keeps the resourceVersion", func(cp *lodiav1alpha1.ControlPlane) { cp.ResourceVersion = "1" }, true},
		{"nothing but the resourceVersion", func(*lodiav1alpha1.ControlPlane) {}, false},
		{"a finalizer", func(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = nil }, false},
		{"the creationTimestamp", func(cp *lodiav1alpha1.ControlPlane) { cp.CreationTimestamp = metav1.NewTime(time.Now()) }, false},
		{"a label, which no copy holds", func(cp *lodiav1alpha1.ControlPlane) { cp.Labels = map[string]string{"example.com/label": "a"} }, false},
		{"the message of a condition kept whole", func(cp *lodiav1alpha1.ControlPlane) { cp.Status.Conditions[0].Message = "b" }, false},
		{"the transition time of a condition kept whole", func(cp *lodiav1alpha1.ControlPlane) {
			cp.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Now())
		}, false},
		{"the reason of a condition held by its status", func(cp *lodiav1alpha1.ControlPlane) { cp.Status.Conditions[0].Reason = "Other" }, false},
		{"the status of a condition held by its status", func(cp *lodiav1alpha1.ControlPlane) { cp.Status.Conditions[0].Status = metav1.ConditionTrue }, true},
		{"a condition held while True, from False to Unknown", func(cp *lodiav1alpha1.ControlPlane) { cp.Status.Conditions[1].Status = metav1.ConditionUnknown }, false},
		{"a condition held while True, from False to True", func(cp *lodiav1alpha1.ControlPlane) { cp.Status.Conditions[1].Status = metav1.ConditionTrue }, true},
		{"the generation", func(cp *lodiav1alpha1.ControlPlane) { cp.Generation = 2 }, true},
		{"the UID", func(cp *lodiav1alpha1.ControlPlane) { cp.UID = "b" }, true},
		{"the spec", func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Version = "v1.38.1" }, true},
	} {
		after := controlPlane()
		after.ResourceVersion = "2"
		c.change(after)
		if got := watch.Update(event.UpdateEvent{ObjectOld: controlPlane(), ObjectNew: after}); got != c.wakes {
			t.Errorf("an update of %s wakes: %t, want %t", c.name, got, c.wakes)
		}
	}
}

func TestAnEndpointWakesByWhetherItIsThereAndByItsAPIServer(t *testing.T) {
	endpoint := wake.On(func(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
		c := wake.Copy(cp)
		c.Status.Endpoint = cp.Status.Endpoint
		return c
	}, func(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
		wake.Clear(c)
		wake.Endpoint(c)
		return c
	})
	at := func(host string, port int32) lodiav1alpha1.HostPort {
		return lodiav1alpha1.HostPort{Host: host, Port: port}
	}
	for _, c := range []struct {
		name          string
		before, after lodiav1alpha1.EndpointStatus
		wakes         bool
	}{
		{"an endpoint without an API server", lodiav1alpha1.EndpointStatus{}, lodiav1alpha1.EndpointStatus{Konnectivity: at("a", 8132)}, true},
		{"another konnectivity", lodiav1alpha1.EndpointStatus{APIServer: at("a", 443), Konnectivity: at("a", 8132)}, lodiav1alpha1.EndpointStatus{APIServer: at("a", 443), Konnectivity: at("b", 8132)}, false},
		{"another API server port", lodiav1alpha1.EndpointStatus{APIServer: at("a", 443)}, lodiav1alpha1.EndpointStatus{APIServer: at("a", 6443)}, true},
	} {
		before, after := controlPlane(), controlPlane()
		after.ResourceVersion = "2"
		before.Status.Endpoint, after.Status.Endpoint = c.before, c.after
		if got := endpoint.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}); got != c.wakes {
			t.Errorf("%s wakes: %t, want %t", c.name, got, c.wakes)
		}
	}
}

func TestAnObjectReadWholeWakesForAllButTheMessagesOfTheConditionsNamed(t *testing.T) {
	own := wake.ButForMessages(func(backup *lodiav1alpha1.Backup) []metav1.Condition { return backup.Status.Conditions }, lodiav1alpha1.ConditionReady)
	stored := func() *lodiav1alpha1.Backup {
		return &lodiav1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "nightly", UID: "a", Generation: 1, ResourceVersion: "1", ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "a"}}},
			Status: lodiav1alpha1.BackupStatus{Conditions: []metav1.Condition{
				{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: "Example", Message: "a", ObservedGeneration: 1},
				{Type: "Another", Status: metav1.ConditionFalse, Reason: "Example", Message: "a", ObservedGeneration: 1},
			}},
		}
	}
	for _, c := range []struct {
		name   string
		change func(*lodiav1alpha1.Backup)
		wakes  bool
	}{
		{"a resync, which keeps the resourceVersion", func(b *lodiav1alpha1.Backup) { b.ResourceVersion = "1" }, true},
		{"nothing but the resourceVersion", func(*lodiav1alpha1.Backup) {}, false},
		{"the managed fields", func(b *lodiav1alpha1.Backup) { b.ManagedFields[0].Manager = "b" }, false},
		{"the message of a condition named", func(b *lodiav1alpha1.Backup) { b.Status.Conditions[0].Message = "b" }, false},
		{"the message of another condition", func(b *lodiav1alpha1.Backup) { b.Status.Conditions[1].Message = "b" }, true},
		{"the message and the reason of a condition named", func(b *lodiav1alpha1.Backup) {
			b.Status.Conditions[0].Message, b.Status.Conditions[0].Reason = "b", "Other"
		}, true},
		{"the status of a condition named", func(b *lodiav1alpha1.Backup) { b.Status.Conditions[0].Status = metav1.ConditionTrue }, true},
		{"the generation that a condition named describes", func(b *lodiav1alpha1.Backup) { b.Status.Conditions[0].ObservedGeneration = 2 }, true},
		{"the transition time of a condition named", func(b *lodiav1alpha1.Backup) {
			b.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Now())
		}, true},
		{"a condition that has come", func(b *lodiav1alpha1.Backup) {
			b.Status.Conditions = append(b.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionCopyDeleted})
		}, true},
		{"the start", func(b *lodiav1alpha1.Backup) { b.Status.StartTime = new(metav1.Now()) }, true},
		{"an annotation", func(b *lodiav1alpha1.Backup) { b.Annotations = map[string]string{"example.com/note": "a"} }, true},
		{"a finalizer", func(b *lodiav1alpha1.Backup) { b.Finalizers = []string{lodiav1alpha1.RestoreSourceFinalizer} }, true},
		{"the deletion", func(b *lodiav1alpha1.Backup) { b.DeletionTimestamp = new(metav1.Now()) }, true},
	} {
		before, after := stored(), stored()
		after.ResourceVersion = "2"
		c.change(after)
		if got := own.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}); got != c.wakes {
			t.Errorf("an update of %s wakes: %t, want %t", c.name, got, c.wakes)
		}
		if before.Status.Conditions[0].Message != "a" || before.ResourceVersion != "1" || before.ManagedFields[0].Manager != "a" {
			t.Errorf("the watch changed the cached object of an update of %s: %+v", c.name, before)
		}
	}
}

func TestALabelledObjectWakesForItsControlPlane(t *testing.T) {
	labelled := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev-ca-bundle", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}}}
	if got, want := wake.Labelled(t.Context(), labelled), (types.NamespacedName{Namespace: "team-a", Name: "dev"}); len(got) != 1 || got[0].NamespacedName != want {
		t.Errorf("an object of dev's in team-a brings %v, want a pass over %s", got, want)
	}
	labelled.Labels = nil
	if got := wake.Labelled(t.Context(), labelled); len(got) > 0 {
		t.Errorf("an object without the label brings %v", got)
	}
}
