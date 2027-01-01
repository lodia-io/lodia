// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"go.lodia.io/lodia/internal/etcddruid"
)

func TestAnEtcdBringsAPassOnlyForWhatAPassReads(t *testing.T) {
	with := func(conditionType druidv1alpha1.ConditionType, status druidv1alpha1.ConditionStatus) *druidv1alpha1.Etcd {
		return &druidv1alpha1.Etcd{Status: druidv1alpha1.EtcdStatus{Conditions: []druidv1alpha1.Condition{{Type: conditionType, Status: status, LastUpdateTime: metav1.Now()}}}}
	}
	for conditionType, want := range map[druidv1alpha1.ConditionType]bool{
		druidv1alpha1.ConditionTypeScaleOperationComplete: true,
		druidv1alpha1.ConditionTypeReady:                  false, druidv1alpha1.ConditionTypeBackupReady: false, druidv1alpha1.ConditionTypeAllMembersReady: false,
	} {
		update := event.UpdateEvent{ObjectOld: with(conditionType, druidv1alpha1.ConditionTrue), ObjectNew: with(conditionType, druidv1alpha1.ConditionFalse)}
		if got := (&etcddruid.Engine{}).StoreChanged().Update(update); got != want {
			t.Errorf("a change of etcd-druid's %s brings a pass: %t, want %t", conditionType, got, want)
		}
	}
	listing := func(status druidv1alpha1.EtcdMemberConditionStatus) *druidv1alpha1.Etcd {
		return &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd"}, Status: druidv1alpha1.EtcdStatus{Members: []druidv1alpha1.EtcdMemberStatus{{Name: "dev-etcd-0", Status: status}}}}
	}
	if !(&etcddruid.Engine{}).StoreChanged().Update(event.UpdateEvent{ObjectOld: listing(druidv1alpha1.EtcdMemberStatusNotReady), ObjectNew: listing(druidv1alpha1.EtcdMemberStatusReady)}) {
		t.Error("etcd-druid lists the member that a scale-in keeps as ready, and no pass comes")
	}
}

func TestAStatefulSetBringsAPassOnlyForWhatAPassReads(t *testing.T) {
	now := metav1.Now()
	for name, c := range map[string]struct {
		change func(*appsv1.StatefulSet)
		want   bool
	}{
		"its generation":           {func(s *appsv1.StatefulSet) { s.Generation = 2 }, true},
		"its owner":                {func(s *appsv1.StatefulSet) { s.OwnerReferences[0].UID = "b" }, true},
		"its deletion":             {func(s *appsv1.StatefulSet) { s.DeletionTimestamp = &now }, false},
		"its members":              {func(s *appsv1.StatefulSet) { s.Status.Replicas = 1 }, true},
		"its ready members":        {func(s *appsv1.StatefulSet) { s.Status.ReadyReplicas = 1 }, true},
		"its updated members":      {func(s *appsv1.StatefulSet) { s.Status.UpdatedReplicas = 1 }, true},
		"its available members":    {func(s *appsv1.StatefulSet) { s.Status.AvailableReplicas = 1 }, true},
		"what its controller saw":  {func(s *appsv1.StatefulSet) { s.Status.ObservedGeneration = 1 }, true},
		"its revision":             {func(s *appsv1.StatefulSet) { s.Status.CurrentRevision = "rev" }, false},
		"an annotation of another": {func(s *appsv1.StatefulSet) { s.Annotations = map[string]string{"example.com/seen": "yes"} }, false},
	} {
		before := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Generation: 1, OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(metav1.ObjectMeta{Name: "dev-etcd", UID: "a"})}}}
		after := before.DeepCopy()
		c.change(after)
		if got := (&etcddruid.Engine{}).RolloutChanged().Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}); got != c.want {
			t.Errorf("a change of %s brings a pass: %t, want %t", name, got, c.want)
		}
	}
}
