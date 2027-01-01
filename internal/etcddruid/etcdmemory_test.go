// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
)

func storeAlone(t *testing.T) (*etcddruid.Store, client.Client) {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, druidv1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(etcd).Build()
	store, err := (&etcddruid.Engine{}).Get(t.Context(), cl, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	return store, cl
}

func TestTheMembersPodsSayTheMemoryOfEtcdAndWhetherItRanOutSince(t *testing.T) {
	since := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	ended := func(code int32, reason string, after time.Duration) corev1.ContainerState {
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason, FinishedAt: metav1.NewTime(since.Add(after))}}
	}
	runs := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	for name, row := range map[string]struct {
		limits []string
		status corev1.ContainerStatus
		limit  string
		killed bool
	}{
		"the least of three":             {limits: []string{"8Gi", "4Gi", "6Gi"}, limit: "4Gi"},
		"two without a limit":            {limits: []string{"0", "4Gi", "0"}, limit: "4Gi"},
		"none with one":                  {limits: []string{"0", "0"}, limit: "0"},
		"killed, and not started again":  {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: ended(137, "OOMKilled", time.Second)}, limit: "4Gi", killed: true},
		"killed, and running again":      {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(137, "OOMKilled", 0)}, limit: "4Gi", killed: true},
		"killed before":                  {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(137, "OOMKilled", -time.Second)}, limit: "4Gi"},
		"killed, and the cause missed":   {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(137, "Error", time.Second)}, limit: "4Gi", killed: true},
		"ended for another cause":        {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "etcd", State: runs, LastTerminationState: ended(2, "Error", time.Second)}, limit: "4Gi"},
		"the sidecar killed, etcd still": {limits: []string{"4Gi"}, status: corev1.ContainerStatus{Name: "backup-restore", State: runs, LastTerminationState: ended(137, "OOMKilled", time.Second)}, limit: "4Gi"},
	} {
		t.Run(name, func(t *testing.T) {
			store, c := storeAlone(t)
			for i, limit := range row.limits {
				pod, err := druidtest.MemberPod(t.Context(), c, "team-a", "dev", i)
				if err != nil {
					t.Fatal(err)
				}
				with := func(name, memory string) corev1.Container {
					return corev1.Container{Name: name, Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)}}}
				}
				pod.Spec.Containers = []corev1.Container{with("backup-restore", "1Gi"), with("etcd", limit)}
				if err := c.Update(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{row.status}
				if err := c.Status().Update(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
			}
			limit, killed, err := (&etcddruid.Engine{}).EtcdMemory(t.Context(), c, store, since)
			if want := resource.MustParse(row.limit); err != nil || limit != want.Value() || killed != row.killed {
				t.Errorf("the pods say a limit of %d bytes, and that memory killed one: %t (%v), want %d and %t", limit, killed, err, want.Value(), row.killed)
			}
		})
	}
}
