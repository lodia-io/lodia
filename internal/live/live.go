// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package live reads from the API server what a writer decides from in a ControlPlane's status, since the cache can be behind the writer's own last write
// (docs/decisions/independent-controllers.md).
// The reader must not be a cache.
// A read fails while the cache still holds a deleted predecessor of the name, and the pass is tried again.
package live

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func Object(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*lodiav1alpha1.ControlPlane, error) {
	return conditions(ctx, reader, cp, nil)
}

func Conditions(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) error {
	_, err := conditions(ctx, reader, cp, conditionTypes)
	return err
}

// Datastore also returns the resourceVersion of its read, for a write that is decided from it.
// cp keeps its own, since the rest of it is still the cached copy.
func Datastore(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) (string, error) {
	current, err := conditions(ctx, reader, cp, conditionTypes)
	if err != nil {
		return "", err
	}
	cp.Status.Datastore, cp.Status.Snapshots, cp.Status.Restore, cp.Status.MemberRestore, cp.Status.Components = current.Status.Datastore, current.Status.Snapshots, current.Status.Restore, current.Status.MemberRestore, current.Status.Components
	return current.ResourceVersion, nil
}

func Components(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) error {
	current, err := conditions(ctx, reader, cp, conditionTypes)
	if err != nil {
		return err
	}
	cp.Status.Components, cp.Status.Endpoint, cp.Status.MemberRestore, cp.Status.ServiceAccount = current.Status.Components, current.Status.Endpoint, current.Status.MemberRestore, current.Status.ServiceAccount
	return nil
}

func Rehearsal(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) error {
	current, err := conditions(ctx, reader, cp, conditionTypes)
	if err != nil {
		return err
	}
	cp.Status.Rehearsal, cp.Status.ServiceAccount = current.Status.Rehearsal, current.Status.ServiceAccount
	return nil
}

func Addons(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) error {
	current, err := conditions(ctx, reader, cp, conditionTypes)
	if err != nil {
		return err
	}
	cp.Status.Addons, cp.Status.Components = current.Status.Addons, current.Status.Components
	return nil
}

func CertificatesNotAfter(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) error {
	current, err := conditions(ctx, reader, cp, conditionTypes)
	if err != nil {
		return err
	}
	cp.Status.CertificatesNotAfter = current.Status.CertificatesNotAfter
	return nil
}

func Nodes(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) error {
	current, err := conditions(ctx, reader, cp, conditionTypes)
	if err != nil {
		return err
	}
	cp.Status.Nodes, cp.Status.Health = current.Status.Nodes, current.Status.Health
	return nil
}

func conditions(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, conditionTypes []string) (*lodiav1alpha1.ControlPlane, error) {
	current := &lodiav1alpha1.ControlPlane{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(cp), current); err != nil {
		return nil, err
	}
	if current.UID != cp.UID {
		return nil, fmt.Errorf("ControlPlane %s/%s has UID %s, not %s", cp.Namespace, cp.Name, current.UID, cp.UID)
	}
	for _, conditionType := range conditionTypes {
		meta.RemoveStatusCondition(&cp.Status.Conditions, conditionType)
		if c := meta.FindStatusCondition(current.Status.Conditions, conditionType); c != nil {
			cp.Status.Conditions = append(cp.Status.Conditions, *c)
		}
	}
	return current, nil
}
