// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (gateway || loadbalancer || restore || rotation)

package e2e

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func conditionAt(ctx context.Context, k8s client.Client, key client.ObjectKey, conditionType string, status metav1.ConditionStatus, reason string) (*lodiav1alpha1.ControlPlane, error) {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		return nil, err
	}
	c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
	if c == nil || c.Status != status || c.Reason != reason || c.ObservedGeneration != cp.Generation {
		return nil, fmt.Errorf("%s of %s is %+v at generation %d", conditionType, key, c, cp.Generation)
	}
	return cp, nil
}
