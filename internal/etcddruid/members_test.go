// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"
	"time"

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
)

func TestTheEngineSaysOfItsMembersWhatTheirCertificatesGoBy(t *testing.T) {
	const twoWeeks = 14 * 24 * time.Hour
	const refuse = "the members of Etcd dev-etcd refuse each other's certificates until all have restarted: delete its pods, all at once, since one that is deleted alone starts with its old certificates again"
	for _, c := range []struct {
		name           string
		members        int32
		served         bool
		status         appsv1.StatefulSetStatus
		bucket, reason string
		want           contract.EtcdMembers
		note           string
	}{
		{"three that run the generation", 3, true, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 3, UpdatedReplicas: 3, AvailableReplicas: 3}, "", "",
			contract.EtcdMembers{Generation: 7, Ready: true, Ahead: twoWeeks}, ""},
		{"three of which one is away", 3, true, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 3, UpdatedReplicas: 3, AvailableReplicas: 2}, "", "",
			contract.EtcdMembers{Generation: 7, Ahead: twoWeeks}, ""},
		{"three that roll", 3, true, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 3, UpdatedReplicas: 1, AvailableReplicas: 2}, "", "",
			contract.EtcdMembers{Generation: 7, Ahead: twoWeeks}, refuse},
		{"three whose request nobody has served yet", 3, false, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 3, AvailableReplicas: 3}, "", "",
			contract.EtcdMembers{Generation: 7, Ahead: twoWeeks}, ""},
		{"three whose snapshots fail", 3, true, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 3, UpdatedReplicas: 3, AvailableReplicas: 3}, "False", lodiav1alpha1.ReasonBackupFailed,
			contract.EtcdMembers{Generation: 7, Ready: true, Ahead: twoWeeks}, ""},
		{"one that rolls", 1, true, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 1, AvailableReplicas: 1}, "", "",
			contract.EtcdMembers{Generation: 7}, ""},
		{"one whose snapshots fail", 1, true, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}, "False", lodiav1alpha1.ReasonBackupFailed,
			contract.EtcdMembers{Generation: 7, Ready: true, Stranded: true}, ""},
		{"one whose snapshots arrive", 1, true, appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}, "True", lodiav1alpha1.ReasonBackupSucceeded,
			contract.EtcdMembers{Generation: 7, Ready: true}, ""},
	} {
		run := "second"
		if !c.served {
			run = "first"
		}
		etcd := &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", UID: "a", Generation: 1, Annotations: map[string]string{
				lodiav1alpha1.OperatorRevisionAnnotation: "v2", lodiav1alpha1.EtcdReconcileRequestedAnnotation: "1/v2/first",
			}},
			Spec: druidv1alpha1.EtcdSpec{Replicas: c.members, Etcd: druidv1alpha1.EtcdConfig{ClientUrlTLS: &druidv1alpha1.TLSConfig{ServerTLSSecretRef: corev1.SecretReference{Name: "dev-etcd-server-7"}}}},
			Status: druidv1alpha1.EtcdStatus{ObservedGeneration: new(int64(1)), LastOperation: &druidapicommon.LastOperation{
				RunID: run, Type: druidv1alpha1.LastOperationTypeReconcile, State: druidv1alpha1.LastOperationStateSucceeded,
			}},
		}
		reader := holding(t, etcd, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", Generation: 1, OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(etcd.ObjectMeta)}},
			Status:     c.status,
		})
		e := &etcddruid.Engine{}
		store := storeOf(t, e, reader)
		rollout, err := e.Rollout(t.Context(), reader, reader, &etcddruid.Memory{}, store)
		if err != nil {
			t.Fatal(err)
		}
		cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
		if c.reason != "" {
			cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionBackupReady, Status: metav1.ConditionStatus(c.bucket), Reason: c.reason}}
		}
		if got := e.Members(cp, store, rollout); got != c.want {
			t.Errorf("%s: the engine says %+v, want %+v", c.name, got, c.want)
		}
		if got := store.ApartNote(rollout); got != c.note {
			t.Errorf("%s: where the members refuse each other the note is %q, want %q", c.name, got, c.note)
		}
	}
	if got := (&etcddruid.Engine{}).Members(&lodiav1alpha1.ControlPlane{}, nil, nil); got != (contract.EtcdMembers{}) {
		t.Errorf("without an Etcd the engine says %+v", got)
	}
}
