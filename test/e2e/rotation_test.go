// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (gateway || hold || rotation)

package e2e

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func createRotation(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, name string, spec lodiav1alpha1.CredentialRotationSpec) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	spec.ControlPlaneRef, spec.RequestedBy = lodiav1alpha1.LocalReference{Name: key.Name}, whoAmI(ctx, t, k8s)
	rotation := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: name}, Spec: spec}
	create(ctx, t, k8s, rotation)
	t.Logf("CredentialRotation %s/%s asks, as %s, for the %s of ControlPlane %s to be replaced", rotation.Namespace, rotation.Name, rotation.Spec.RequestedBy, spec.Credential, key.Name)
	return rotation
}

func rotationReads(ctx context.Context, t *testing.T, k8s client.Client, rotation *lodiav1alpha1.CredentialRotation, reason string, timeout time.Duration) {
	t.Helper()
	var ready *metav1.Condition
	until(ctx, t, timeout, "CredentialRotation "+rotation.Name+" reads "+reason, func(ctx context.Context) error {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(rotation), rotation); err != nil {
			return err
		}
		if ready = meta.FindStatusCondition(rotation.Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || ready.Reason != reason {
			return fmt.Errorf("Ready is %+v", ready)
		}
		return nil
	})
	t.Logf("%s: %s", reason, ready.Message)
}

func stayedReady(ctx context.Context, t *testing.T, access *tenantAccess, nodes []string, since time.Time) {
	t.Helper()
	for _, name := range nodes {
		node := &corev1.Node{}
		if err := access.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool { return c.Type == corev1.NodeReady })
		if i < 0 {
			t.Errorf("node %s has no Ready condition", name)
			continue
		}
		if c := node.Status.Conditions[i]; c.Status != corev1.ConditionTrue || !c.LastTransitionTime.Time.Before(since) {
			t.Errorf("node %s is Ready %s since %s, want True since before the rotation started at %s", name, c.Status, c.LastTransitionTime.UTC().Format(time.RFC3339), since.UTC().Format(time.RFC3339))
		}
	}
}
