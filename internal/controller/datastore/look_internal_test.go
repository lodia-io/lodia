// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestATenantHasHadAnEtcdWhileThatOrAVolumeOfItIsThere(t *testing.T) {
	const uid = "1"
	claim := func(uid string) corev1.PersistentVolumeClaim {
		return corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{lodiav1alpha1.ControlPlaneUIDLabel: uid}}}
	}
	for _, c := range []struct {
		name string
		look Look
		want bool
	}{
		{name: "nothing"},
		{name: "a StatefulSet and a volume of another", look: Look{foreign: &appsv1.StatefulSet{}, claims: []corev1.PersistentVolumeClaim{claim("2")}}},
		{name: "its StatefulSet", look: Look{etcd: &etcdSet{}}, want: true},
		{name: "a volume of its own beside another's", look: Look{claims: []corev1.PersistentVolumeClaim{claim("2"), claim(uid)}}, want: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", UID: uid}}
			if got := c.look.HadEtcd(cp); got != c.want {
				t.Errorf("it has had an etcd: %t, want %t", got, c.want)
			}
		})
	}
}
