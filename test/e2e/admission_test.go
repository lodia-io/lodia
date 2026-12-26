// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	flooded    = "admission-flooded"
	unlabelled = "admission-unlabelled"
	labelled   = "admission-privileged"
)

func limitedAndRestricted() lodiav1alpha1.Admission {
	return lodiav1alpha1.Admission{
		EventRateLimit: lodiav1alpha1.EventRateLimit{Limits: []lodiav1alpha1.EventLimit{{Type: "Namespace", QPS: 1, Burst: 5}}},
		PodSecurity:    lodiav1alpha1.PodSecurity{Defaults: &lodiav1alpha1.PodSecurityDefaults{Enforce: "restricted"}},
	}
}

func onlyCoreEventsOfAFloodAreRefused(ctx context.Context, t *testing.T, access *tenantAccess) {
	t.Helper()
	create(ctx, t, access.client, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: flooded}})
	about := corev1.ObjectReference{Kind: "ConfigMap", Namespace: flooded, Name: "written"}
	var refused error
	passed := 0
	for ; refused == nil && passed < 50; passed++ {
		refused = access.client.Create(ctx, &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Namespace: flooded, Name: fmt.Sprintf("core-%d", passed)},
			InvolvedObject: about, Reason: "Flood", Type: corev1.EventTypeNormal,
		})
	}
	if !apierrors.IsTooManyRequests(refused) || !strings.Contains(refused.Error(), "limit reached on type Namespace for key "+flooded) {
		t.Fatalf("a flood of core Events got %v after %d, want 429 of the limit on its namespace", refused, passed)
	}
	create(ctx, t, access.client, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: flooded, Name: about.Name}})
	for i := range 2 * passed {
		create(ctx, t, access.client, &eventsv1.Event{
			ObjectMeta: metav1.ObjectMeta{Namespace: flooded, Name: fmt.Sprintf("events-%d", i)},
			EventTime:  metav1.NowMicro(), ReportingController: "lodia.io/e2e", ReportingInstance: "e2e", Action: "Flood", Reason: "Flood", Regarding: about, Type: corev1.EventTypeNormal,
		})
	}
	t.Logf("the limit refused core Event %d and let a ConfigMap and %d Events of events.k8s.io through", passed, 2*passed)
}

func createPrivileged(ctx context.Context, access *tenantAccess, namespace string) error {
	return access.client.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "privileged"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "registry.k8s.io/pause", SecurityContext: &corev1.SecurityContext{Privileged: new(true)}}}},
	}, client.DryRunAll)
}

func onlyALabelLetsAPrivilegedPodIn(ctx context.Context, t *testing.T, access *tenantAccess) {
	t.Helper()
	create(ctx, t, access.client, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: unlabelled}})
	create(ctx, t, access.client, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: labelled, Labels: map[string]string{"pod-security.kubernetes.io/enforce": "privileged"}}})
	until(ctx, t, time.Minute, "the namespace labelled privileged takes a privileged pod", func(ctx context.Context) error {
		return createPrivileged(ctx, access, labelled)
	})
	until(ctx, t, time.Minute, "a namespace without a label refuses it", func(ctx context.Context) error {
		if err := createPrivileged(ctx, access, unlabelled); err == nil || !strings.Contains(err.Error(), `violates PodSecurity "restricted:latest"`) {
			return fmt.Errorf("the answer is %w", err)
		}
		return nil
	})
}

func thePodsOfKubeSystemComeBack(ctx context.Context, t *testing.T, access *tenantAccess) {
	t.Helper()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "admission-no-kubelet", Labels: map[string]string{corev1.LabelOSStable: "linux"}}}
	create(ctx, t, access.client, node)
	defer func() {
		if err := access.client.Delete(context.Background(), node); err != nil {
			t.Error(err)
		}
	}()
	deleted := map[types.UID]bool{}
	pods := func(ctx context.Context) ([]corev1.Pod, error) {
		all := &corev1.PodList{}
		if err := access.client.List(ctx, all, client.InNamespace(metav1.NamespaceSystem)); err != nil {
			return nil, err
		}
		var kept []corev1.Pod
		proxied := false
		for _, pod := range all.Items {
			if !deleted[pod.UID] {
				kept = append(kept, pod)
				proxied = proxied || strings.HasPrefix(pod.Name, "kube-proxy-")
			}
		}
		if !proxied || len(kept) < len(deleted) {
			return nil, fmt.Errorf("kube-system has %d pods, kube-proxy's among them: %t", len(kept), proxied)
		}
		return kept, nil
	}
	var first []corev1.Pod
	until(ctx, t, time.Minute, "kube-proxy has a pod for a Node", func(ctx context.Context) (err error) {
		first, err = pods(ctx)
		return err
	})
	for i := range first {
		if err := client.IgnoreNotFound(access.client.Delete(ctx, &first[i], client.GracePeriodSeconds(0))); err != nil {
			t.Fatal(err)
		}
		deleted[first[i].UID] = true
	}
	until(ctx, t, time.Minute, fmt.Sprintf("the %d pods of kube-system are back", len(first)), func(ctx context.Context) error {
		_, err := pods(ctx)
		return err
	})
}

func admissionIsUpstreamsAgain(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, access *tenantAccess) {
	t.Helper()
	until(ctx, t, time.Minute, "the admission configuration is gone", func(ctx context.Context) error {
		return gone(k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + "-admission-config"}, &corev1.ConfigMap{}))
	})
	if err := createPrivileged(ctx, access, unlabelled); err != nil {
		t.Errorf("without admission a namespace without a label refuses a privileged pod: %v", err)
	}
}
