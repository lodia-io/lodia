// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
)

func TestATenantHasHadAnEtcdWhileThatOrAVolumeOrSnapshotsOfItAreThere(t *testing.T) {
	const uid = "1"
	claim := func(uid string) corev1.PersistentVolumeClaim {
		return corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{lodiav1alpha1.ControlPlaneUIDLabel: uid}}}
	}
	restore := lodiav1alpha1.ControlPlaneSpec{RestoreFrom: lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "backup"}}}
	snapshots := lodiav1alpha1.ControlPlaneStatus{Snapshots: lodiav1alpha1.SnapshotLocation{Provider: "S3", Bucket: "lodia-backups", Prefix: "prod/1"}}
	restored := snapshots
	restored.Restore.BackupRef.Name = "backup"
	for _, c := range []struct {
		name   string
		look   Look
		spec   lodiav1alpha1.ControlPlaneSpec
		status lodiav1alpha1.ControlPlaneStatus
		want   bool
	}{
		{name: "nothing"},
		{name: "an Etcd and a volume of another", look: Look{foreign: &etcddruid.Store{}, claims: []corev1.PersistentVolumeClaim{claim("2")}}},
		{name: "its Etcd", look: Look{etcd: &etcddruid.Store{}}, want: true},
		{name: "a volume of its own beside another's", look: Look{claims: []corev1.PersistentVolumeClaim{claim("2"), claim(uid)}}, want: true},
		{name: "its snapshots", status: snapshots, want: true},
		{name: "the place where a restore copies its snapshots to", spec: restore, status: snapshots},
		{name: "its snapshots since a restore", spec: restore, status: restored, want: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", UID: uid}, Spec: c.spec, Status: c.status}
			if got := c.look.HadEtcd(cp); got != c.want {
				t.Errorf("it has had an Etcd: %t, want %t", got, c.want)
			}
		})
	}
}
